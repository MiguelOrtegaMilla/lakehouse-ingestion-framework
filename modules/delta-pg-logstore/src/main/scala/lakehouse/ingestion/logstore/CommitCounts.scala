package lakehouse.ingestion.logstore

import java.util.regex.Pattern

/**
 * The counts of the operation of a commit, as its first line says them (ADR-0032 §2): a commit
 * that a writer expects a count of is held to it here.
 *
 * Delta gives a LogStore the `commitInfo` of a commit as its first line, a JSON object of one
 * field written as `{"commitInfo":{`, and in it each count of the operation as a name in quotes,
 * a colon and a value of digits in quotes, once, with quotes that are not escaped; no other line
 * of the commit has a count in that form, whatever its rows or what it says of itself, which are
 * escaped (`DeltaCommitMetricsContractSpec`). The count is read from there, with no parser of
 * JSON, as the name of an action is (`CommitLines`): this module sees the API of the LogStore
 * and nothing more (ADR-0012, ADR-0016).
 *
 * '''A line that is not as the contract says is no count''': a first line that is not a
 * `commitInfo`, a count that it does not say, or says twice. A writer that expects a count of
 * such a commit has it refused (fail closed): a Delta that writes them otherwise has commits
 * refused that need not be, and never lets one through that should not. A count that the
 * `commitInfo` does not say is told apart from the rest (`Unsaid`): Delta says no count of the
 * rows that a write adds where it adds no file, and a writer may hold such a commit as one that
 * says 0 (`CommitContext.Expected.inTheFilesAdded`).
 */
private[logstore] object CommitCounts {

  private val CommitInfo = "{\"commitInfo\":{"

  /** The name of a count of the operation of a commit, as Delta names them. */
  private val Name = "[A-Za-z]+".r

  /** Whether a name is one that a count could have, which is all that a writer may expect. */
  def isName(metric: String): Boolean = Name.matches(metric)

  /** Why the first line of a commit says no count of a name that can be read. */
  sealed trait NoCount {
    def why: String
  }

  /** The line is the `commitInfo` of the commit, and does not name the count. */
  final case class Unsaid(metric: String) extends NoCount {
    override def why: String = s"its commitInfo says no count $metric"
  }

  /** The line is no `commitInfo`, or says the count in a way that is not read. */
  final case class Unread(why: String) extends NoCount

  /**
   * The count named `metric` in the first line of a commit, where the line is its `commitInfo`
   * and says the count once; why it is no count, where it is not.
   */
  def of(firstLine: Option[String], metric: String): Either[NoCount, Long] = {
    require(isName(metric), s"no count of a commit is named $metric")
    firstLine match {
      case None => Left(Unread("the commit has no line"))
      case Some(line) if !line.startsWith(CommitInfo) =>
        Left(Unread("the first line of the commit is not its commitInfo"))
      case Some(line) =>
        val said = Pattern.compile("(?<!\\\\)\"" + metric + "\":\"(\\d+)\"").matcher(line)
        val values = Iterator.continually(said.find()).takeWhile(identity).map(_ => said.group(1))
        values.toList match {
          case Nil => Left(Unsaid(metric))
          case one :: Nil =>
            one.toLongOption.toRight(
              Unread(s"its commitInfo says a count $metric that is no number")
            )
          case _ => Left(Unread(s"its commitInfo says the count $metric more than once"))
        }
    }
  }

  /**
   * The count named `metric` less the one named `less`, where the first line of a commit says
   * both: what an overwrite of the rows of a source wrote, which counts as rows that it wrote
   * those of other sources that it copies (`DeltaCommitMetricsContractSpec`). Unsaid where the
   * line says neither, as Delta says neither of such an overwrite that adds no file; where it
   * says one of them alone, it is no count that is read.
   */
  def difference(firstLine: Option[String], metric: String, less: String): Either[NoCount, Long] =
    (of(firstLine, metric), of(firstLine, less)) match {
      case (Right(all), Right(other)) => Right(all - other)
      case (Left(unsaid: Unsaid), Left(_: Unsaid)) => Left(unsaid)
      case (Left(none), _) => Left(Unread(none.why))
      case (_, Left(none)) => Left(Unread(none.why))
    }
}
