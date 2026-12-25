package lakehouse.ingestion.logstore.coordination

import java.util.concurrent.atomic.AtomicLong

/**
 * Whether a store has found its schema at the version of its code, with nothing that put it in
 * doubt since: what lets it read the version once, and not before each thing that it is asked.
 *
 * It is two counts, and the schema is held to be found while they are equal. Whatever puts it
 * in doubt counts one more (`doubt`); a read that finds the version sets the other to what the
 * first was '''before''' the read. So a doubt that comes while a read is under way, on another
 * thread, is not lost to the read, which found the version of before: the counts differ still,
 * and the next thing that the store is asked reads the version again. A read that fails sets
 * nothing.
 */
final private[coordination] class SchemaVersionHeld {

  private val doubted = new AtomicLong(0L)
  private val foundAt = new AtomicLong(-1L)

  /**
   * Reads the version, unless it was found and nothing has put it in doubt since.
   *
   * @param read reads the version, and throws if it is not that of this code
   */
  def orRead(read: => Unit): Unit =
    if (foundAt.get != doubted.get) {
      val asOf = doubted.get
      read
      foundAt.set(asOf)
    }

  /** What was found of the schema no longer holds: the next `orRead` reads. */
  def doubt(): Unit = doubted.incrementAndGet(): Unit
}
