package lakehouse.ingestion.engine.delta

/**
 * Where a write says what whoever started its run is to look at in a table that it writes to,
 * and that fails nothing: beside the log of the run, which has it as a warning of that run. A
 * command gives the one of its error output, where what its configuration is warned of is said
 * too; whatever writes a table with no command behind it gives none.
 */
trait TableWarnings {

  /**
   * @param warning a sentence with no value of a source in it and nothing that ends a line,
   *   the same for a table whichever run says it, so that an invocation can say it once
   */
  def say(warning: String): Unit

  /**
   * Whether the run that these are of is told of `table` for the first time, and it is then
   * told: what the log of a run says once for each table, however many writes it makes to it
   * and however often it is tried again, each of which is a writer of its own (ADR-0033 §4).
   * Of no run, every time is the first.
   */
  def firstOf(table: String): Boolean = true
}

object TableWarnings {

  /** What a write warns of is in the log of its run, and nowhere else. */
  val InTheLogAlone: TableWarnings = _ => ()

  /**
   * Those of one run, which says them where `to` does: the run is told of each table once
   * (`firstOf`), whatever writes to it.
   */
  def ofARun(to: TableWarnings): TableWarnings = new TableWarnings {
    private val told = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    override def say(warning: String): Unit = to.say(warning)
    override def firstOf(table: String): Boolean = told.add(table)
  }
}
