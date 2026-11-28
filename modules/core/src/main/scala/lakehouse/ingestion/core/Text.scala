package lakehouse.ingestion.core

/**
 * A text for a person to read: cut to a length, and shown with nothing in it that is not written.
 *
 * '''Cut''' in characters as Unicode counts them (code points), as PostgreSQL's `char_length`
 * counts them and Spark counts the characters of a record of a quarantine. `String.take` counts
 * the units of UTF-16, and a character outside the first plane is two of them, a pair of
 * surrogates: a cut between the two leaves half of one, which UTF-8 has no bytes for. The driver
 * of PostgreSQL writes `?` in its place, and Delta writes the bytes of a replacement.
 *
 * '''Shown''' with an escape for every character that is not written as itself: a name that a
 * source gives a column, or that a configuration renames, may have a line feed in it, and a line
 * of a log, a message of the control plane or the standard error is to say it, and not to end
 * there and start another that the name wrote.
 */
object Text {

  /**
   * The first `max` characters of `text`, or all of it: never half of one.
   *
   * @param max how many characters, as code points, from 0
   */
  def upTo(text: String, max: Int): String = {
    require(max >= 0, s"a text is cut to 0 characters at the least, not $max")
    // A text of no more units than `max` has no more characters than that.
    if (text.length <= max || text.codePointCount(0, text.length) <= max) text
    else text.substring(0, text.offsetByCodePoints(0, max))
  }

  /**
   * Whether a character is written as itself: not a control or a format character (a bidi
   * control, a space of no width), nor a separator of lines or of paragraphs, nor half of a pair
   * of surrogates.
   */
  def isWritten(codePoint: Int): Boolean = Character.getType(codePoint).toByte match {
    case Character.CONTROL | Character.FORMAT | Character.LINE_SEPARATOR |
        Character.PARAGRAPH_SEPARATOR | Character.SURROGATE =>
      false
    case _ => true
  }

  /**
   * `text` as a line can have it: a tab, a line feed and a carriage return as `\t`, `\n` and
   * `\r`, and every other character that is not written as itself as `\u{XXXX}`, by its code.
   * Nothing else is changed.
   */
  def printable(text: String): String =
    if (text.codePoints().allMatch(c => isWritten(c))) text
    else {
      val shown = new java.lang.StringBuilder(text.length + 8)
      text.codePoints().forEach { codePoint =>
        codePoint match {
          case '\t' => shown.append("\\t")
          case '\n' => shown.append("\\n")
          case '\r' => shown.append("\\r")
          case c if isWritten(c) => shown.appendCodePoint(c)
          case c => shown.append(f"\\u{$c%04X}")
        }
        ()
      }
      shown.toString
    }
}
