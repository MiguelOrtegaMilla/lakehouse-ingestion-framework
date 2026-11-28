package lakehouse.ingestion.core

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

final class TextSpec extends AnyFunSuite with Matchers {

  /** A character outside the first plane: two units of UTF-16, a pair of surrogates. */
  private val Pair = new String(Character.toChars(0x1f600))

  private def halves(text: String): Seq[Int] =
    text
      .codePoints()
      .toArray
      .toSeq
      .filter(codePoint => Character.getType(codePoint) == Character.SURROGATE)

  test("a text no longer than the bound is kept whole") {
    Text.upTo("", 3) shouldBe ""
    Text.upTo("abc", 3) shouldBe "abc"
    Text.upTo("abc", 10) shouldBe "abc"
    // Three characters, four units of UTF-16: no longer than three.
    Text.upTo(s"ab$Pair", 3) shouldBe s"ab$Pair"
  }

  test("a longer text is cut to its first characters, counted as Unicode counts them") {
    Text.upTo("abcdef", 3) shouldBe "abc"
    Text.upTo(s"$Pair$Pair$Pair$Pair", 2) shouldBe s"$Pair$Pair"
    Text.upTo("abc", 0) shouldBe ""
  }

  test("a cut where a pair of surrogates is keeps the pair whole, or leaves it out whole") {
    // `take(3)` keeps "ab" and half of the pair.
    halves(s"ab${Pair}c".take(3)) should have size 1

    Text.upTo(s"ab${Pair}c", 3) shouldBe s"ab$Pair"
    Text.upTo(s"ab${Pair}c", 2) shouldBe "ab"
    halves(Text.upTo(s"ab${Pair}c", 3)) shouldBe empty
  }

  test("a bound below 0 is a mistake of the caller") {
    an[IllegalArgumentException] should be thrownBy Text.upTo("abc", -1)
  }

  test("a text of characters that are written as themselves is shown as it is") {
    Seq("orders", "a\"b", "it's", "t`ick", "a\\b", "ñandú", "n\u0303andu\u0301", "a b", Pair)
      .foreach(text => withClue(text)(Text.printable(text) shouldBe text))
  }

  test("a character that is not written as itself is shown by an escape, and ends no line") {
    Text.printable("a\tb\nc\rd") shouldBe "a\\tb\\nc\\rd"
    Text.printable("ERROR\nINFO forged") shouldBe "ERROR\\nINFO forged"
    // A NUL, an escape of a terminal, DEL, a control of C1, a space of no width, a bidi
    // override, and the separators of lines and of paragraphs.
    Text.printable("\u0000\u001b[2J\u007f\u0085\u200b\u202e\u2028\u2029") shouldBe
      "\\u{0000}\\u{001B}[2J\\u{007F}\\u{0085}\\u{200B}\\u{202E}\\u{2028}\\u{2029}"
    // Half of a pair of surrogates, and a tag character outside the first plane.
    Text.printable("a\ud800b" + new String(Character.toChars(0xe0001))) shouldBe
      "a\\u{D800}b\\u{E0001}"
    Seq('\t', '\n', '\u0000', '\u200b').foreach(c => Text.isWritten(c.toInt) shouldBe false)
    Seq('a', 'ñ', '\u0303', ' ').foreach(c => Text.isWritten(c.toInt) shouldBe true)
  }
}
