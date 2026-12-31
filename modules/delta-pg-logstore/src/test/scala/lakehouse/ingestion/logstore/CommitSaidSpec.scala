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

  test("what a commit says of itself is read whatever its length") {
    // A commit says what its rows change of the schema of its table by names and types, beside
    // the state of its sequence: tens of thousands of characters, for a batch that adds some
    // hundreds of columns, and every quote of them after a backslash. It is read with no stack
    // that grows with it.
    val added = (1 to 1000)
      .map(n => s"""{"name":"a_column_that_the_source_added_$n","type":"STRING"}""")
      .mkString(",")
    val long = s"""{"run_id":"r","schema":{"added":[$added]},$State}"""
    long.length should be > 60000
    CommitSaid.lacks(Some(info(written(long))), State) shouldBe None
    CommitSaid.lacks(Some(info(written(long.replace("2026-11-19", "2026-11-20")))), State) shouldBe
      Some("what its commitInfo says of the commit (userMetadata) does not have it")
    // And one far longer than any that the engine writes.
    val longer = s"""{"run_id":"r","padding":"${"\\\"x" * (1 << 20)}",$State}"""
    CommitSaid.lacks(Some(info(written(longer))), State) shouldBe None
  }

  test("a text that does not end, or that ends after a backslash, is no text of the commit") {
    val nothing = Some("its commitInfo says nothing of the commit (no userMetadata)")
    CommitSaid.lacks(Some(s"""{"commitInfo":{"userMetadata":"${written(State)}"""), State) shouldBe
      nothing
    CommitSaid.lacks(Some("""{"commitInfo":{"userMetadata":"x\"""), "x") shouldBe nothing
    // A quote after a backslash does not end it, and one after two does.
    CommitSaid.lacks(Some("""{"commitInfo":{"userMetadata":"a\"b"}}"""), "b") shouldBe None
    CommitSaid.lacks(Some("""{"commitInfo":{"userMetadata":"a\\"b"}}"""), "b") shouldBe
      Some("what its commitInfo says of the commit (userMetadata) does not have it")
    // The name after a quote that does not end the text is of the text, and names nothing.
    CommitSaid.lacks(
      Some("""{"commitInfo":{"userMetadata":"a\","userMetadata":"b"}}"""),
      "b"
    ) shouldBe Some("what its commitInfo says of the commit (userMetadata) does not have it")
  }

  test("the operation of a commit is the one that its commitInfo names, and no other text") {
    // The first line of a RESTORE as Delta 4.4.1 writes it (`DeltaKernelDomainContractSpec`).
    val restore =
      """{"commitInfo":{"timestamp":1767000000000,"operation":"RESTORE","operationParameters":""" +
        """{"version":1,"timestamp":null},"readVersion":3,"isolationLevel":"Serializable",""" +
        """"isBlindAppend":false,"operationMetrics":{"numRestoredFiles":"0"},""" +
        """"engineInfo":"Apache-Spark/4.1.4 Delta-Lake/4.4.1","txnId":"t"}}"""
    CommitSaid.operation(Some(restore)) shouldBe Some("RESTORE")
    CommitSaid.operation(Some(info("{}"))) shouldBe Some("WRITE")
    // Wherever the name is in the commitInfo.
    CommitSaid.operation(Some("""{"commitInfo":{"operation":"RESTORE"}}""")) shouldBe
      Some("RESTORE")
    CommitSaid.operation(
      Some("""{"commitInfo":{"userMetadata":"{}","tags":{"a":["b"]},"operation":"MERGE"}}""")
    ) shouldBe Some("MERGE")

    // What a writer says of its commit may spell it, and so may a parameter of an operation:
    // neither is the operation.
    val spelt = written("""{"operation":"RESTORE"}""")
    CommitSaid.operation(Some(info(spelt))) shouldBe Some("WRITE")
    CommitSaid.operation(
      Some(s"""{"commitInfo":{"userMetadata":"$spelt","operation":"WRITE"}}""")
    ) shouldBe Some("WRITE")
    CommitSaid.operation(
      Some(
        """{"commitInfo":{"operationParameters":{"operation":"RESTORE"},"operation":"WRITE"}}"""
      )
    ) shouldBe Some("WRITE")
    CommitSaid.operation(
      Some("""{"commitInfo":{"tags":["operation","RESTORE"],"note":"operation"}}""")
    ) shouldBe None
    // A name that only starts or ends as it does.
    CommitSaid.operation(
      Some("""{"commitInfo":{"operationX":"RESTORE","an operation":"RESTORE"}}""")
    ) shouldBe None

    // No commitInfo, no operation in it, one that is no text, or a line that does not end.
    CommitSaid.operation(None) shouldBe None
    CommitSaid.operation(Some("""{"add":{"path":"operation","operation":"RESTORE"}}""")) shouldBe
      None
    CommitSaid.operation(Some("""{"commitInfo":{"timestamp":1}}""")) shouldBe None
    CommitSaid.operation(Some("""{"commitInfo":{"operation":7}}""")) shouldBe None
    CommitSaid.operation(Some("""{"commitInfo":{"operation":"RESTO""")) shouldBe None
    CommitSaid.operation(Some("""{"commitInfo":{"userMetadata":"x""")) shouldBe None
    // After the commitInfo ends, nothing is of it.
    CommitSaid.operation(Some("""{"commitInfo":{"timestamp":1}},"operation":"RESTORE"}""")) shouldBe
      None
    // Read whatever the length of what the commit says of itself.
    val long = s"""{"commitInfo":{"userMetadata":"${"\\\"x" * (1 << 20)}","operation":"RESTORE"}}"""
    CommitSaid.operation(Some(long)) shouldBe Some("RESTORE")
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
