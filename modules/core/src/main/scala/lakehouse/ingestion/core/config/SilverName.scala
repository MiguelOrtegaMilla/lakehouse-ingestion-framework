package lakehouse.ingestion.core.config

import java.util.Locale

/**
 * The name that a column of Bronze has in Silver (ADR-0028 §10): `snake_case`, by a function of
 * the name alone. Bronze keeps a column as its source names it, `OrderId` or `order-id`, and
 * Silver names every column one way.
 *
 * It is here, with the configuration, because validation needs it before any data is read: two
 * columns that a source declares and that come to one name are a mistake of its file, and so is
 * a column that comes to a name of the engine's. The transformation gives the columns their
 * names by the same function.
 *
 * The rules, in this order:
 *
 *  - a word starts at an upper-case letter that follows a digit or a letter that is not in
 *    upper case (`orderId`, `line2Text`), and at the last upper-case letter of a run of them
 *    that a lower-case letter follows (`HTTPStatus` is `http_status`);
 *  - every run of characters that are neither letters nor digits is one underscore, the
 *    underscores that the name has among them: `order-id`, `order.id` and `order__id` are
 *    `order_id`. One at the start or at the end stays, as one: `_id` is `_id`;
 *  - every letter is in lower case, by no language's rules (`Locale.ROOT`).
 *
 * A digit starts no word and ends none: `address2` and `utf8` stay as they are. A letter is a
 * letter of any alphabet, and a mark that is written over a letter is of its letter: a name is
 * not put into one form of Unicode, since Bronze tells its columns apart by the name as it is.
 * Two names of Bronze may come to one name of Silver, `OrderId` and `order_id`: that is for
 * whoever uses this to refuse, since a name says nothing of the others.
 */
object SilverName {

  def of(bronze: String): String = {
    val points = bronze.codePoints().toArray
    val out = new java.lang.StringBuilder(bronze.length + 8)
    // Whether the last thing written is an underscore: a run of separators writes one.
    var separated = false
    var index = 0
    while (index < points.length) {
      val point = points(index)
      if (!ofWord(point)) {
        if (!separated) out.append('_')
        separated = true
      } else {
        if (!separated && index > 0 && startsWord(points, index)) out.append('_')
        out.appendCodePoint(point)
        separated = false
      }
      index += 1
    }
    out.toString.toLowerCase(Locale.ROOT)
  }

  private val Marks: Set[Int] = Set(
    Character.NON_SPACING_MARK,
    Character.COMBINING_SPACING_MARK,
    Character.ENCLOSING_MARK
  ).map(_.toInt)

  private def isMark(point: Int): Boolean = Marks(Character.getType(point))

  private def ofWord(point: Int): Boolean = Character.isLetterOrDigit(point) || isMark(point)

  /** Whether the letter at `index`, which follows a letter or a digit, is the first of a word. */
  private def startsWord(points: Array[Int], index: Int): Boolean = {
    val point = points(index)
    // The letter before, under whatever marks are written over it.
    val before = points(points.lastIndexWhere(!isMark(_), index - 1).max(0))
    def lowerAfter: Boolean = index + 1 < points.length && Character.isLowerCase(points(index + 1))
    Character.isUpperCase(point) && (!Character.isUpperCase(before) || lowerAfter)
  }
}
