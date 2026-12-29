package lakehouse.ingestion.logstore

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a commit says of itself as its first line has it (ADR-0037 §1), in the form that
 * `DeltaCommitMetricsContractSpec` pins of what Delta 4.4.1 writes.
 */
final class CommitSaidSpec extends AnyFunSuite with Matchers {

  // What a writer gave Delta, and how Delta wrote it in the line of its commitInfo.
  private val State = """"state":{"format":1,"after":{"watermark":{"value":"2026-11-19"}}}"""
  private def info(userMetadata: String): String =
    """{"commitInfo":{"timestamp":1,"operation":"WRITE","operationMetrics":""" +
      s"""{"numOutputRows":"4"},"userMetadata":"$userMetadata","engineInfo":"Delta-Lake/4.4.1"}}"""
  private def written(text: String): String = text.replace("\\", "\\\\").replace("\"", "\\\"")

  test("a text is found in what the commit says of itself, as Delta wrote it") {
    val said = info(written(s"""{"run_id":"r","batch_seq":7,$State}"""))
    CommitSaid.lacks(Some(said), State) shouldBe None
    CommitSaid.lacks(Some(said), """"batch_seq":7""") shouldBe None
    // A text with a backslash and a quote of its own, which Delta escapes each again.
    val quoted = """"state":{"after":{"watermark":{"value":"a \"b\" \\ c"}}}"""
    CommitSaid.lacks(Some(info(written(s"{$quoted}"))), quoted) shouldBe None
  }

  test("a commit that says another thing, or the text elsewhere than in what it says of itself") {
    val does = Some("what its commitInfo says of the commit (userMetadata) does not have it")
    CommitSaid.lacks(Some(info(written("""{"run_id":"r","batch_seq":7}"""))), State) shouldBe does
    CommitSaid.lacks(
      Some(info(written(s"""{"run_id":"r",${State.replace("19", "20")}}"""))),
      State
    ) shouldBe does
    // Not escaped, it is no part of a text: it is of the commitInfo itself, or of nothing.
    val beside =
      s"""{"commitInfo":{"timestamp":1,$State,"userMetadata":"{}","engineInfo":"Delta-Lake/4.4.1"}}"""
    CommitSaid.lacks(Some(beside), State) shouldBe does
    // In another text of the commitInfo, as a parameter of its operation is.
    val inAParameter =
      """{"commitInfo":{"operationParameters":{"predicate":"""" + written(State) +
        """"},"userMetadata":"{}"}}"""
    CommitSaid.lacks(Some(inAParameter), State) shouldBe does
  }

  test("a line that is not as Delta writes what a commit says of itself says nothing") {
    CommitSaid.lacks(None, State) shouldBe Some("the commit has no line")
    CommitSaid.lacks(Some("""{"add":{"path":"p"}}"""), State) shouldBe
      Some("the first line of the commit is not its commitInfo")
    CommitSaid.lacks(Some("""{"commitInfo":{"timestamp":1,"operation":"WRITE"}}"""), State) shouldBe
      Some("its commitInfo says nothing of the commit (no userMetadata)")
    // What a text of the commit names is not the name of the commitInfo.
    CommitSaid.lacks(
      Some("""{"commitInfo":{"operationParameters":{"p":"\"userMetadata\":\"x\""}}}"""),
      "x"
    ) shouldBe Some("its commitInfo says nothing of the commit (no userMetadata)")
    CommitSaid.lacks(
      Some(s"""{"commitInfo":{"userMetadata":"${written(State)}","userMetadata":"{}"}}"""),
      State
    ) shouldBe Some("its commitInfo says what the commit says of itself more than once")
  }
}
