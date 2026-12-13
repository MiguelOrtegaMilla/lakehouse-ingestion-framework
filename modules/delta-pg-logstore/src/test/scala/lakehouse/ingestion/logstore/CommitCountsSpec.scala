package lakehouse.ingestion.logstore

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The counts of a commit as its first line says them (ADR-0032 §2), in the form that
 * `DeltaCommitMetricsContractSpec` pins of what Delta 4.4.1 writes.
 */
final class CommitCountsSpec extends AnyFunSuite with Matchers {

  import CommitCounts.{Unread, Unsaid}

  private val Info =
    """{"commitInfo":{"timestamp":1,"operation":"MERGE","operationMetrics":{"numSourceRows":"3",""" +
      """"numTargetRowsInserted":"1","numOutputRows":"4"},"engineInfo":"Delta-Lake/4.4.1"}}"""

  test("a count is read of the commitInfo, by its name") {
    CommitCounts.of(Some(Info), "numSourceRows") shouldBe Right(3L)
    CommitCounts.of(Some(Info), "numOutputRows") shouldBe Right(4L)
  }

  test("what is escaped is no count: what a commit says of itself, or a value of a row") {
    val said =
      """{"commitInfo":{"userMetadata":"{\"numOutputRows\":\"999\"}","operationMetrics":""" +
        """{"numOutputRows":"2"}}}"""
    CommitCounts.of(Some(said), "numOutputRows") shouldBe Right(2L)
    CommitCounts.of(
      Some("""{"commitInfo":{"userMetadata":"{\"numOutputRows\":\"9\"}"}}"""),
      "numOutputRows"
    ) shouldBe Left(Unsaid("numOutputRows"))
  }

  test("a line that is not as Delta writes a count is none: it is held to nothing that passes") {
    CommitCounts.of(None, "numOutputRows") shouldBe Left(Unread("the commit has no line"))
    CommitCounts.of(Some("""{"add":{"path":"p"}}"""), "numOutputRows") shouldBe
      Left(Unread("the first line of the commit is not its commitInfo"))
    CommitCounts.of(
      Some("""{"commitInfo":{"a":{"numOutputRows":"1"},"b":{"numOutputRows":"2"}}}"""),
      "numOutputRows"
    ) shouldBe Left(Unread("its commitInfo says the count numOutputRows more than once"))
    CommitCounts.of(Some("""{"commitInfo":{"numOutputRows":1}}"""), "numOutputRows") shouldBe
      Left(Unsaid("numOutputRows"))
  }

  test("a count that the commitInfo does not name is told apart from one that is not read") {
    Unsaid("numOutputRows").why shouldBe "its commitInfo says no count numOutputRows"
    CommitCounts.of(Some(Info), "numCopiedRows") shouldBe Left(Unsaid("numCopiedRows"))
  }

  test("a count less another is read where the commitInfo says both, and unsaid where neither") {
    val copied =
      """{"commitInfo":{"operationMetrics":{"numCopiedRows":"1","numOutputRows":"3"}}}"""
    CommitCounts.difference(Some(copied), "numOutputRows", "numCopiedRows") shouldBe Right(2L)
    // Neither: as Delta says of an overwrite of the rows of a source that adds no file.
    CommitCounts.difference(Some(Info), "numCopiedRows", "numDeletedRows") shouldBe
      Left(Unsaid("numCopiedRows"))
    // One alone is no count that is read, whichever it is.
    CommitCounts.difference(Some(Info), "numOutputRows", "numCopiedRows") shouldBe
      Left(Unread("its commitInfo says no count numCopiedRows"))
    CommitCounts.difference(Some(Info), "numCopiedRows", "numOutputRows") shouldBe
      Left(Unread("its commitInfo says no count numCopiedRows"))
    CommitCounts.difference(None, "numOutputRows", "numCopiedRows") shouldBe
      Left(Unread("the commit has no line"))
  }

  test("a name that no count has is no expectation") {
    an[IllegalArgumentException] should be thrownBy CommitCounts.of(Some(Info), "num.*")
    an[IllegalArgumentException] should be thrownBy
      CommitContext.Expected.exactly("num Rows", 1L)
    an[IllegalArgumentException] should be thrownBy
      CommitContext.Expected.exactly("numOutputRows", 1L).less("num Rows")
    an[IllegalArgumentException] should be thrownBy
      CommitContext.Expected.exactly("numOutputRows", 1L).less("numOutputRows")
  }
}
