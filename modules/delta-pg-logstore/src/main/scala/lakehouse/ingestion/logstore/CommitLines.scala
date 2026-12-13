package lakehouse.ingestion.logstore

/**
 * What the lines of a commit say it may change of its table (ADR-0026 §2): whether it may
 * change the metadata or the protocol, which is what a writer that shaped its rows against an
 * earlier version is held to. And whether it adds a file of data, an `add` (ADR-0032 §2): a
 * commit that does not say the count of the rows in the files that it adds is held as one that
 * says 0 where it adds none.
 *
 * Delta gives a LogStore one line for each action of a commit: a JSON object of one field,
 * named after the action, whose value is an object, written as `{"<name>":{` with nothing
 * between the brace and the name (`DeltaLogStoreContractSpec`, "What Delta gives the LogStore to
 * write in a commit"). The name is read from there, with no parser of JSON: this module sees the
 * API of the LogStore and nothing more (ADR-0012, ADR-0016).
 *
 *  - '''A change:''' `metaData` and `protocol`. Every commit that changes the metadata or the
 *    protocol of a table has one of them, and one of them is enough.
 *  - '''Known, and no change:''' `commitInfo`, `add`, `remove`, `txn`, `cdc` and
 *    `domainMetadata`. What a writer shapes its rows against is the schema and the
 *    configuration of the table, in its metadata, and the features of its protocol; a domain is
 *    none of them. With row tracking on, every append has a `domainMetadata` line.
 *  - '''A line that is not known is a change, always''': an action that is not one of these, and
 *    a line that does not start as the contract says. A Delta that writes them otherwise makes
 *    this refuse commits that it need not refuse, and never lets one through (fail closed).
 */
private[logstore] object CommitLines {

  /** The actions that are known to leave the metadata and the protocol of a table as they are. */
  val Unchanging: Set[String] =
    Set("commitInfo", "add", "remove", "txn", "cdc", "domainMetadata")

  /** The name of the action of a line, if the line starts as Delta writes one: `{"<name>":{`. */
  def actionOf(line: String): Option[String] =
    if (!line.startsWith("{\"")) None
    else {
      val end = line.indexOf('"', 2)
      Option.when(end > 2 && line.startsWith("\":{", end))(line.substring(2, end))
    }

  /** Whether a line may change the metadata or the protocol: all but one that is known not to. */
  def mayChange(line: String): Boolean = !actionOf(line).exists(Unchanging.contains)

  /**
   * The lines of a commit as they are written, and what they say once they all are. It reads
   * each line as it goes by, and keeps none: a commit is not held in memory for this.
   */
  final class Marking(lines: Iterator[String]) extends Iterator[String] {

    private var changing = false
    private var adding = false

    override def hasNext: Boolean = lines.hasNext

    override def next(): String = {
      val line = lines.next()
      if (!changing && mayChange(line)) changing = true
      if (!adding && actionOf(line).contains(Add)) adding = true
      line
    }

    /**
     * Whether a line of the commit may change the metadata or the protocol of the table.
     *
     * @throws IllegalStateException not every line has gone by: what they say is not known yet
     */
    def changesMetadata: Boolean = whenAllWentBy(changing)

    /**
     * Whether a line of the commit adds a file of data to the table: an `add`, and not the file
     * of its change data, a `cdc`.
     *
     * @throws IllegalStateException not every line has gone by: what they say is not known yet
     */
    def addsAFile: Boolean = whenAllWentBy(adding)

    private def whenAllWentBy(said: Boolean): Boolean = {
      if (lines.hasNext)
        throw new IllegalStateException("what a commit may change is asked before all its lines")
      said
    }
  }

  /** The action that adds a file of data to a table. */
  private val Add = "add"
}
