package lakehouse.ingestion.logstore.coordination

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * When a store reads the version of its schema again (`SchemaVersionHeld`; ADR-0036, as built
 * in P12.8): once, again after whatever put it in doubt, and again where the doubt came while
 * a read was under way, which the test makes come inside the read itself.
 */
final class SchemaVersionHeldSpec extends AnyFunSuite with Matchers {

  /** A version that is held, and how many times it was read. */
  final private class Counted {
    val held = new SchemaVersionHeld
    var reads = 0
    def asked(): Unit = held.orRead(reads += 1)
  }

  test("the version is read once, and not for each thing that the store is asked") {
    val version = new Counted
    version.asked()
    version.asked()
    version.asked()
    version.reads shouldBe 1
  }

  test("a doubt has the version read again, once") {
    val version = new Counted
    version.asked()
    version.held.doubt()
    version.asked()
    version.asked()
    version.reads shouldBe 2
  }

  test("a read that fails finds nothing: the next thing that is asked reads again") {
    val version = new Counted
    val another = new IllegalStateException("the schema is at another version")
    the[IllegalStateException] thrownBy version.held.orRead(throw another) shouldBe another
    version.asked()
    version.reads shouldBe 1
    version.asked()
    version.reads shouldBe 1
  }

  test("a doubt that comes while the version is read is not lost to that read") {
    // Another thread is told that the schema is of another version while this one reads the
    // version of before: the read found what no longer holds, and is not to settle it.
    val version = new Counted
    version.held.orRead {
      version.reads += 1
      version.held.doubt()
    }
    version.reads shouldBe 1
    version.asked()
    version.reads shouldBe 2
    // That one settled it.
    version.asked()
    version.reads shouldBe 2
  }
}
