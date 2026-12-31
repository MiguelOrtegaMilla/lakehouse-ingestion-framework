package lakehouse.ingestion.logstore

import java.io.IOException
import java.util.concurrent.atomic.{AtomicIntegerArray, AtomicLongArray}

import lakehouse.ingestion.logstore.coordination.TableUri
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.slf4j.LoggerFactory

/**
 * A point of the commit protocol where a test makes a writer stop, wait or fail (ADR-0004
 * §7.1). Each is the border between two of the states a crash can leave behind (§3.8).
 *
 * @param key its name in a configuration key
 */
sealed abstract class FaultPoint(val key: String)

object FaultPoint {

  /** The temporary file is written and the version is still free: nothing has happened yet. */
  case object BeforeInsert extends FaultPoint("beforeInsert")

  /** The version is taken: the commit is durable, and not visible yet. */
  case object AfterInsert extends FaultPoint("afterInsert")

  /** The commit is visible, and its entry is not marked complete yet. */
  case object AfterPublish extends FaultPoint("afterPublish")

  val All: Seq[FaultPoint] = Seq(BeforeInsert, AfterInsert, AfterPublish)
}

/** What a writer does when it reaches a fault point of a commit. Outside tests: nothing. */
trait FaultHooks {

  /** @param table the table whose commit the writer is in */
  def at(point: FaultPoint, table: TableUri): Unit
}

object FaultHooks {

  val Off: FaultHooks = (_, _) => ()

  /** The setting that makes a writer wait at `point`; under Spark, with `spark.hadoop.` first. */
  def delayKey(point: FaultPoint): String = s"lakehouse.logstore.fault.${point.key}.delayMs"

  /**
   * The setting that keeps the waits to the commits of one table, which it names by its path,
   * however it is spelled; under Spark, with `spark.hadoop.` first. Without it, every commit
   * waits.
   */
  val TableKey: String = "lakehouse.logstore.fault.table"

  /**
   * The setting that has the first commits wait for nothing: how many times a writer passes a
   * point that the configuration delays, in the commits that wait, before one waits there;
   * under Spark, with `spark.hadoop.` first. Without it, the first waits.
   *
   * A command that commits to its table more than once is held so inside the commit that a test
   * kills it in: a `VACUUM` commits before it deletes anything and after, and what it leaves
   * when it is killed inside the second is not what it leaves inside the first.
   */
  val AfterKey: String = "lakehouse.logstore.fault.after"

  /**
   * The hooks a configuration selects. A configuration can only make a writer wait, which is
   * how the stress test widens the windows between the steps of a commit in writers that are
   * separate JVMs (ADR-0004 §7.3), and how a test holds a process at a point to kill it there
   * (P7.10). Stopping or failing a writer takes a test's own hooks.
   *
   * The waits are of every commit, or of the commits of one table, where the configuration
   * names it (`TableKey`): a process commits to more tables than the one that a test kills it
   * in, and to some of them first, and which of its commits comes first is not the test's to
   * know.
   *
   * The first commits may pass each point with no wait, as many as the configuration says
   * (`AfterKey`), counted by the hooks of one LogStore: delta-spark has one of a table in a
   * process, and a commit that another library makes to the table, as Delta Kernel does, goes
   * through a LogStore of its own, which counts its own.
   *
   * The first wait at each point is said, as it begins, with the table of its commit: a test
   * that kills a writer in it knows from what the process printed that it is there. The waits
   * after it are not, so that the many commits of a stress run do not fill its logs; a LogStore
   * has hooks of its own.
   */
  @throws[IOException]
  def from(conf: Configuration): FaultHooks = {
    val delays = delaysIn(conf).toMap
    if (delays.isEmpty) Off
    else {
      val only = tableIn(conf)
      val after = afterIn(conf)
      val passed = new AtomicIntegerArray(FaultPoint.All.size)
      val said = new AtomicIntegerArray(FaultPoint.All.size)
      (point, table) =>
        delays
          .get(point)
          .filter(_ => only.forall(_ == table))
          .filter(_ => passed.getAndIncrement(FaultPoint.All.indexOf(point)) >= after)
          .foreach { millis =>
            if (said.compareAndSet(FaultPoint.All.indexOf(point), 0, 1))
              logger.warn(
                "A writer waits {} ms at {} of a commit of {}, as {} asks; the waits after it " +
                  "at that point are not said. Fault hooks are for tests only.",
                millis,
                point.key,
                table,
                delayKey(point)
              )
            Thread.sleep(millis)
            waits.incrementAndGet(FaultPoint.All.indexOf(point)): Unit
          }
    }
  }

  private val logger = LoggerFactory.getLogger(classOf[FaultHooks])

  private val waits = new AtomicLongArray(FaultPoint.All.size)

  /**
   * How many times writers of this JVM have waited at `point` because a configuration asked for
   * it. A run that widens a window with these hooks reports the count, to show that the wait
   * was in the path of the commits it measured: one that was not would prove nothing.
   */
  def waitsAt(point: FaultPoint): Long = waits.get(FaultPoint.All.indexOf(point))

  /**
   * The waits a configuration asks for, in milliseconds, in the order of the protocol. A
   * LogStore announces them when it is created, so that none stays on unnoticed.
   */
  @throws[IOException]
  def delaysIn(conf: Configuration): Seq[(FaultPoint, Long)] =
    FaultPoint.All.flatMap { point =>
      Option(conf.get(delayKey(point))).map(_.trim).filter(_.nonEmpty).map { text =>
        val millis = text.toLongOption.filter(_ >= 0).getOrElse {
          throw new IOException(s"${delayKey(point)} must be a number of milliseconds, 0 or more")
        }
        point -> millis
      }
    }

  /**
   * The table whose commits alone wait, if the configuration names one: by the key that it is
   * coordinated under, which every spelling of its path has (`TableIdentity`).
   */
  @throws[IOException]
  def tableIn(conf: Configuration): Option[TableUri] =
    tableNamedIn(conf).map { text =>
      try {
        val path = new Path(text)
        TableIdentity.of(path, path.getFileSystem(conf))
      } catch {
        // A text that is no path, and a location that no table of this LogStore can be at.
        case e @ (_: IllegalArgumentException | _: IOException) =>
          throw new IOException(s"$TableKey must be the path of a table: ${e.getMessage}", e)
      }
    }

  /**
   * How many times a writer passes each point that the configuration delays before one waits
   * there: none, unless the configuration says so.
   */
  @throws[IOException]
  def afterIn(conf: Configuration): Int =
    Option(conf.get(AfterKey)).map(_.trim).filter(_.nonEmpty).fold(0) { text =>
      text.toIntOption.filter(_ >= 0).getOrElse {
        throw new IOException(s"$AfterKey must be a number of commits, 0 or more")
      }
    }

  /** That table as the configuration names it, which a LogStore says when it is created. */
  def tableNamedIn(conf: Configuration): Option[String] =
    Option(conf.get(TableKey)).map(_.trim).filter(_.nonEmpty)
}
