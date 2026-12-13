package lakehouse.ingestion.logstore

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a line of a commit says it may change of its table (ADR-0026 §2). What lines Delta gives
 * a LogStore, and how it writes them, is `DeltaLogStoreContractSpec`'s subject; this is what the
 * LogStore reads in them.
 */
final class CommitLinesSpec extends AnyFunSuite with Matchers {

  import CommitLines._

  private def line(action: String): String = s"""{"$action":{"path":"part-0.parquet"}}"""

  test("a metaData or a protocol line may change the table") {
    Seq("metaData", "protocol").foreach { action =>
      withClue(s"$action: ")(mayChange(line(action)) shouldBe true)
    }
  }

  test("the lines of the actions known to leave the table as it is change nothing") {
    Seq("commitInfo", "add", "remove", "txn", "cdc", "domainMetadata").foreach { action =>
      withClue(s"$action: ")(mayChange(line(action)) shouldBe false)
    }
  }

  test("a domainMetadata line, as row tracking writes one with every append, changes nothing") {
    val rowTracking =
      """{"domainMetadata":{"domain":"delta.rowTracking","configuration":"{\"rowIdHighWaterMark\":1}","removed":false}}"""
    actionOf(rowTracking) shouldBe Some("domainMetadata")
    mayChange(rowTracking) shouldBe false
  }

  test("a line of an action that is not known may change the table, always") {
    // Actions of the protocol that no commit of this project has, and one of a later Delta.
    Seq("checkpointMetadata", "sidecar", "newActionOfALaterDelta", "Add", "metadata").foreach {
      action => withClue(s"$action: ")(mayChange(line(action)) shouldBe true)
    }
  }

  test("a line that does not start as Delta writes one may change the table, always") {
    val notAsWritten = Seq(
      "",
      "{}",
      """ {"add":{}}""",
      """{ "add":{}}""",
      """{"add" :{}}""",
      """{"add": {}}""",
      """{"add":"part-0.parquet"}""",
      """{"add":[]}""",
      """{"":{}}""",
      """["add",{}]""",
      // A name with a quote escaped in it is read up to the quote, and is no action.
      """{"a\"dd":{}}""",
      "add"
    )
    notAsWritten.foreach { written =>
      withClue(s"[$written]: ") {
        actionOf(written).filter(Unchanging.contains) shouldBe None
        mayChange(written) shouldBe true
      }
    }
  }

  test("the lines of a commit go through as they are, and say once all are through") {
    val creation = LakeFixture.Creation
    val marking = new Marking(creation.iterator)
    marking.toList shouldBe creation
    marking.changesMetadata shouldBe true

    val append = new Marking(LakeFixture.append(1).iterator ++ Iterator(line("commitInfo")))
    append.toList should have size 2
    append.changesMetadata shouldBe false

    val nothing = new Marking(Iterator.empty)
    nothing.toList shouldBe empty
    nothing.changesMetadata shouldBe false
  }

  test("one line that may change the table is enough, wherever it is") {
    val lines = Seq(line("commitInfo"), line("add"), line("metaData"), line("add"))
    val marking = new Marking(lines.iterator)
    marking.toList shouldBe lines
    marking.changesMetadata shouldBe true
  }

  test("what a commit may change is not asked before all its lines are through") {
    val marking = new Marking(Iterator(line("add"), line("metaData")))
    marking.next() shouldBe line("add")
    an[IllegalStateException] should be thrownBy marking.changesMetadata
    an[IllegalStateException] should be thrownBy marking.addsAFile
  }

  test("a commit adds a file of data by an add line, and by no other") {
    def adds(lines: String*): Boolean = {
      val marking = new Marking(lines.iterator)
      marking.toList shouldBe lines
      marking.addsAFile
    }
    adds(line("commitInfo"), line("txn"), line("remove"), line("add")) shouldBe true
    adds(line("commitInfo"), line("txn"), line("remove")) shouldBe false
    // The file of the change data of a commit, and a name that only starts as that of the action.
    adds(line("commitInfo"), line("cdc"), line("addFile")) shouldBe false
    adds() shouldBe false
  }
}
