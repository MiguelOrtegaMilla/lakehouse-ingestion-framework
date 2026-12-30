package lakehouse.ingestion.logstore

import scala.annotation.tailrec

/**
 * What a commit says of itself, as its first line has it (ADR-0037 §1): a commit that its writer
 * holds to say something is held to it here.
 *
 * Delta gives a LogStore the `commitInfo` of a commit as its first line, a JSON object of one
 * field written as `{"commitInfo":{`, and in it what the writer of the commit said of it
 * (`userMetadata`) as one text in quotes, once, with the quotes and the backslashes of the text
 * escaped by a backslash and nothing else of it changed, where it has no control character
 * (`DeltaCommitMetricsContractSpec`). The text is read from there, with no parser of JSON, as a
 * count of the commit is (`CommitCounts`): this module sees the API of the LogStore and nothing
 * more (ADR-0012, ADR-0016).
 *
 * '''A line that is not as the contract says says nothing''': a first line that is not a
 * `commitInfo`, one with no `userMetadata`, or with two. A writer that holds such a commit to
 * say something has it refused (fail closed): a Delta that writes them otherwise has commits
 * refused that need not be, and never lets one through that should not.
 */
private[logstore] object CommitSaid {

  private val CommitInfo = "{\"commitInfo\":{"

  /** The name in quotes, a colon, and the quote that opens the text. */
  private val UserMetadata = "\"userMetadata\":\""

  /**
   * Why the first line of a commit does not say `text` in what the commit says of itself; none,
   * where it does.
   *
   * @param text what the commit is to say, as its writer gave it to Delta, before Delta wrote
   *   it in a line of JSON: a part of what it says, looked for whole
   */
  def lacks(firstLine: Option[String], text: String): Option[String] = firstLine match {
    case None => Some("the commit has no line")
    case Some(line) if !line.startsWith(CommitInfo) =>
      Some("the first line of the commit is not its commitInfo")
    case Some(line) =>
      texts(line, from = 0, found = Nil) match {
        case Nil => Some("its commitInfo says nothing of the commit (no userMetadata)")
        case one :: Nil =>
          Option.when(!one.contains(escaped(text)))(
            "what its commitInfo says of the commit (userMetadata) does not have it"
          )
        case _ => Some("its commitInfo says what the commit says of itself more than once")
      }
  }

  /**
   * The texts that the line has under the name, each as the line has it, escaped: the name in
   * quotes that are not escaped, a colon, and a text up to the next quote that is not escaped,
   * where a backslash takes the character after it with it. A text that does not end is none.
   *
   * By a loop over the characters of the line, and by no regular expression: what a commit says
   * of itself is tens of thousands of characters where its rows change much of the schema of
   * their table, every quote of them after a backslash, and an expression that takes one
   * character or one escape at a time is matched by `java.util.regex` with a frame of the stack
   * for each, which a long text overflows.
   */
  @tailrec
  private def texts(line: String, from: Int, found: List[String]): List[String] =
    line.indexOf(UserMetadata, from) match {
      case -1 => found.reverse
      case at if at > 0 && line.charAt(at - 1) == '\\' =>
        texts(line, at + 1, found)
      case at =>
        val start = at + UserMetadata.length
        closing(line, start) match {
          case -1 => found.reverse
          case end => texts(line, end + 1, line.substring(start, end) :: found)
        }
    }

  /** Where the quote is that ends the text that starts at `at`; -1, where the text does not end. */
  @tailrec
  private def closing(line: String, at: Int): Int =
    if (at >= line.length) -1
    else
      line.charAt(at) match {
        case '"' => at
        case '\\' => closing(line, at + 2)
        case _ => closing(line, at + 1)
      }

  /** A text as it is inside a text of JSON: its backslashes and its quotes, each after a backslash. */
  private def escaped(text: String): String =
    text.replace("\\", "\\\\").replace("\"", "\\\"")
}
