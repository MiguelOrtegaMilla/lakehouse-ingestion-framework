package lakehouse.ingestion.engine.control

import lakehouse.ingestion.core.config.SourceId

/**
 * What a message that says to run a source adds for one that is disabled: the command `run`
 * does nothing for it (`enabled: false`), with nothing opened and its code that of a run that
 * went well, where the commands of an operator go on for it. A message that gives `run` as the
 * way on is of a state that somebody is to end, and says so.
 */
object DisabledSource {

  def enabledFirst(source: SourceId): String =
    s"Where $source is disabled (enabled: false), it is enabled first: a run of it does " +
      "nothing while it is"
}
