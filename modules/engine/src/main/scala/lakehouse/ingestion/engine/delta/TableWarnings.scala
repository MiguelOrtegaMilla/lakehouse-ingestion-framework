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
}

object TableWarnings {

  /** What a write warns of is in the log of its run, and nowhere else. */
  val InTheLogAlone: TableWarnings = _ => ()
}
