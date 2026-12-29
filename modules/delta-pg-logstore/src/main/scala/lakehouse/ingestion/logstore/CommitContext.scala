package lakehouse.ingestion.logstore

import java.util.concurrent.atomic.LongAdder
import java.util.{Objects, UUID}

import lakehouse.ingestion.logstore.coordination.WriterEpoch

/**
 * The run that a thread's Delta commits are made for (ADR-0004 §3.7).
 *
 * Delta gives a LogStore the file to write and nothing about who asked for it. An application
 * that wants its commits attributed makes one context for a run and writes inside it:
 *
 * {{{
 * val commits = CommitContext.forRun(runId)
 * commits.attribute { rejected.write.format("delta").mode("append").save(quarantine) }
 * commits.attribute { rows.write.format("delta").mode("append").save(bronze) }
 * audit.finished(runId, commitContention = commits.contention)
 * }}}
 *
 * While the block runs, each commit that `PostgresLogStore` writes on the same thread records
 * the run in its coordination entry, and each version such a commit loses to another writer is
 * counted here. Of those, the ones lost at the `INSERT` are counted apart: they are the times
 * that two writers were inside the same commit at once.
 *
 * '''The thread is the caller's.''' Delta writes a commit on the thread that called the
 * operation (ADR-0004 §8, item 3), and that thread alone is in the context. A thread started
 * inside the block does not inherit it: pools outlive the block, and a later commit under the
 * wrong run is worse than a commit under none.
 *
 * '''The run is best effort.''' Naming a run cannot fail a commit, and a commit outside any
 * context is as good as one inside: its entry has no run. A commit that a writer took and
 * another process finished keeps the run of the writer that took it.
 *
 * '''The epoch is not''' (ADR-0019). A context that says under which epoch its run commits
 * holds every commit made in it to that epoch: one takes its version only while the epoch is
 * the one in force under its key, and is refused otherwise
 * (`EpochNotInForceException`). It is how a run that lost its turn at some work, and does not
 * know it yet, is kept from committing anything more. A context that names no epoch, and a
 * commit outside any context, are held to none. A context may hold its commits to the epochs
 * of other keys as well (ADR-0033 §3): work of others that its run holds while it commits, as a
 * compaction holds the leases of the sources that write what it compacts. A commit then takes
 * its version only while every one of them is in force, and its entry says the epoch of its own
 * run all the same.
 *
 * '''Nor is the base''' (ADR-0026). A write that shapes what it commits against a version of a
 * table enters the context with the table and that version, `basedOn(table, version)`, on the
 * thread that writes. The first commit of that table that the block writes names the version,
 * and is refused where a commit after it may have changed the metadata or the protocol of the
 * table (`TableChangedSinceBaseException`). A version that the commit loses to another writer
 * does not spend the base: Delta tries the same commit at the next version, which names it. A
 * commit of the table after the one written names none: Delta makes it in the operation of the
 * write, after its commit, as a compaction is, of the table as that commit left it. Nor does a
 * commit of another table. Both are the run's, under its epoch, all the same. The base is of
 * the thread and of the block, and not of the context: one context is entered on several
 * threads, and each write has a shape of its own. A commit entered with `attribute` names no
 * base, and is held to none.
 *
 * '''Nor is the count''' (ADR-0032). A write that knows how many rows its commit is to say it
 * wrote enters the context with the table and what it expects, `expecting(table, count)`, on the
 * thread that writes: the name of a count of the operation of the commit and a number, or a
 * number asked for as the commit is made. The first commit of that table that
 * the block writes is held to it, and is refused where its first line says another count, or
 * none (`CountNotExpectedException`); a version that it loses to another writer does not spend
 * the expectation, and the next is held to it too. A count of the rows in the files that the
 * commit adds may be left unsaid by a commit that adds none, which is then held as one that says
 * 0 (`Expected.inTheFilesAdded`); and a count may be expected less another that the commit says
 * (`Expected.less`). A commit of the table after the one written
 * is held to nothing, as it names no base. A block that expects a count may name a base inside
 * it, or the other way round: each holds the first commit of its table.
 *
 * '''Nor is what the commit says of itself''' (ADR-0037 §1). A write whose commit is to say
 * something of itself, as the commit of the rows of a batch says the state of its sequence,
 * enters the context with the table and that text, `saying(table, text)`, on the thread that
 * writes. The first commit of that table that the block writes is held to it, and is refused
 * where what it says of itself (its `userMetadata`) does not have the text
 * (`NotSaidException`); a version that it loses to another writer does not spend it. It is held
 * beside a base and a count, each of which holds the same commit.
 *
 * One context may be entered on several threads at once, and any number of times.
 *
 * @param epoch the epoch that the commits of the run are made under, if it has one
 * @param alsoHeldTo the epochs of other keys that its commits are held to as well
 */
final class CommitContext private (
    val runId: UUID,
    val epoch: Option[WriterEpoch],
    val alsoHeldTo: Seq[WriterEpoch] = Nil
) {

  private val lostInLog = new LongAdder
  private val lostAtInsert = new LongAdder

  /**
   * Runs `body` with this thread's commits attributed to the run. Inside another context, this
   * one applies until `body` ends, and then the outer one again.
   */
  def attribute[A](body: => A): A = CommitContext.entered(this, None, None, None)(body)

  /**
   * Runs `body` as `attribute` does, and has the first commit of `table` that it writes on this
   * thread name `base` (ADR-0026): the version of the table that what it commits was shaped
   * against, or -1 where there was no table. A commit is refused where a commit after `base` may
   * have changed the metadata or the protocol of the table.
   *
   * @param table where the table is, as Delta is given it: the table of a commit is told by the
   *   LogStore as it tells the table of its log (`TableIdentity`), so the path of the table
   *   through a link, or without a scheme, is the table
   */
  def basedOn[A](table: String, base: Long)(body: => A): A = {
    require(base >= -1, s"the base of a commit is a version of its table, or -1: $base")
    CommitContext.entered(
      this,
      Some(new CommitContext.Base(table, base)),
      expectedHere,
      sayingHere
    )(body)
  }

  /**
   * Runs `body` as `attribute` does, and holds the first commit of `table` that it writes on
   * this thread to `count` (ADR-0032): one that says another count, or none, is refused, with
   * nothing of it committed. A base that the thread named in this context is kept.
   *
   * @param table where the table is, as Delta is given it, as for `basedOn`
   */
  def expecting[A](table: String, count: CommitContext.Expected)(body: => A): A =
    CommitContext.entered(
      this,
      baseHere,
      Some(new CommitContext.Expectation(table, count)),
      sayingHere
    )(body)

  /**
   * Runs `body` as `attribute` does, and holds the first commit of `table` that it writes on
   * this thread to what it says of itself (ADR-0037 §1): one whose `userMetadata` does not have
   * `text` in it, or that says nothing of itself, is refused, with nothing of it committed. A
   * base and a count that the thread named in this context are kept.
   *
   * @param table where the table is, as Delta is given it, as for `basedOn`
   * @param text what the commit is to say of itself, as its writer gives it to Delta: a part of
   *   the text, which is looked for whole
   */
  def saying[A](table: String, text: String)(body: => A): A = {
    require(text.nonEmpty, "a commit is held to something that it says of itself")
    CommitContext.entered(
      this,
      baseHere,
      expectedHere,
      Some(new CommitContext.Saying(table, text))
    )(body)
  }

  /** The base that the calling thread named in this context, which a block inside it keeps. */
  private def baseHere: Option[CommitContext.Base] =
    Option(CommitContext.onThisThread.get()).filter(_.context eq this).flatMap(_.base)

  /** And the count that it expects in this context. */
  private def expectedHere: Option[CommitContext.Expectation] =
    Option(CommitContext.onThisThread.get()).filter(_.context eq this).flatMap(_.expected)

  /** And what it holds a commit to say of itself in this context. */
  private def sayingHere: Option[CommitContext.Saying] =
    Option(CommitContext.onThisThread.get()).filter(_.context eq this).flatMap(_.saying)

  /**
   * How many times a commit of this run found its version taken by another writer, so far. Each
   * time, Delta looked for a logical conflict with the winner and, finding none, tried the
   * next version: this is the cost of sharing a table, not a failure (ADR-0010).
   */
  def contention: Long = lostInLog.sum() + lostAtInsert.sum()

  /**
   * How many of those versions the writer lost at the `INSERT`: when it looked, the version's
   * commit was not in the log, so it prepared its own commit and claimed the version, and the
   * claim found another writer's. The two writers were inside the commit of one version at the
   * same time, which is the moment a LogStore without mutual exclusion loses a commit. The
   * rest of `contention` are versions whose commit was already in the log when the writer
   * looked: it was merely behind, as it would be on any LogStore.
   */
  def contentionAtInsert: Long = lostAtInsert.sum()

  /** @param atInsert whether the claim found the version taken, and not the look at the log */
  private[logstore] def versionLost(atInsert: Boolean): Unit =
    if (atInsert) lostAtInsert.increment() else lostInLog.increment()

  override def toString: String =
    s"CommitContext($runId${epoch.fold("")(e => s", $e")}" +
      (if (alsoHeldTo.isEmpty) "" else alsoHeldTo.mkString(", held to ", ", ", "")) + ")"
}

object CommitContext {

  /**
   * The base of a block: the table that it is of, as the block names it, and the version; and
   * whether a commit of the table in the block was written naming it.
   *
   * @param table where the table is, as Delta is given it
   */
  final private[logstore] class Base(val table: String, val version: Long) {

    // Of the thread that entered the block alone, as the block is.
    private var named = false

    /** Whether a commit of its table in its block was written naming it: one after names none. */
    def spent: Boolean = named

    /** A commit of its table was written naming it. */
    def spend(): Unit = named = true
  }

  /**
   * What a writer expects a count of the operation of a commit to be (ADR-0032 §2): its name, as
   * Delta names the counts of a commit, and a number, exactly.
   *
   * @param number the number, asked for as the commit is made: a count that the writer makes as
   *   it writes is whole by then, and not before (ADR-0032 §3)
   * @param inFilesAdded whether the count is of the rows in the files that the commit adds, as
   *   the writer says (`inTheFilesAdded`)
   * @param lessOf the count that the count named `metric` is taken less of, if any (`less`)
   */
  final class Expected private (
      val metric: String,
      number: () => Long,
      val inFilesAdded: Boolean = false,
      val lessOf: Option[String] = None
  ) {
    require(CommitCounts.isName(metric), s"no count of a commit is named $metric")
    lessOf.foreach { other =>
      require(CommitCounts.isName(other), s"no count of a commit is named $other")
      require(other != metric, s"a count is not taken less of itself: $metric")
    }

    /** The number, as it is when it is asked for. */
    def count: Long = number()

    /**
     * The same, of the count named `metric` less the one named `other`, which the commit is to
     * say both of: an overwrite of the rows of a source counts as rows that it wrote those of
     * other sources that it copies, and says them apart, as `numCopiedRows`
     * (`DeltaCommitMetricsContractSpec`). One that says neither is a commit that says no count;
     * one that says one alone is refused.
     */
    def less(other: String): Expected =
      new Expected(metric, number, inFilesAdded, Some(other))

    /** What is expected, with `count` as its number: as a refusal says it. */
    def withCount(count: Long): String =
      s"$metric${lessOf.fold("")(other => s" less $other")} $count"

    /**
     * The same, of a count of the rows in the files that the commit adds, which Delta does not
     * say of every commit that adds none: an overwrite of the rows of a source that writes none
     * says no count of them (`DeltaCommitMetricsContractSpec`). A commit that does not say it
     * is held to it as one that says 0, where no line of it adds a file; one with a line that
     * does is refused, as a commit that says no count is. That is decided once the lines of the
     * commit have all gone by, before its version is taken, and every other commit by its first
     * line. A count of the rows that a `MERGE` was given is no such count: a `MERGE` that adds
     * no file may have been given rows.
     */
    def inTheFilesAdded: Expected =
      new Expected(metric, number, inFilesAdded = true, lessOf)

    override def toString: String = withCount(count)
  }

  object Expected {

    /** The count is `number`. */
    def exactly(metric: String, number: Long): Expected = new Expected(metric, () => number)

    /** The count is what `number` says as the commit is made. */
    def askedAtCommit(metric: String, number: () => Long): Expected =
      new Expected(metric, number)
  }

  /**
   * What a block expects of the first commit of its table: as a base, of the thread that entered
   * the block alone, and spent once a commit of its table was written held to it.
   *
   * @param table where the table is, as Delta is given it
   */
  final private[logstore] class Expectation(val table: String, val expected: Expected) {
    private var held = false

    /** Whether a commit of its table in its block was written held to it. */
    def spent: Boolean = held

    /** A commit of its table was written held to it. */
    def spend(): Unit = held = true
  }

  /**
   * What a block holds the first commit of its table to say of itself: as a base, of the thread
   * that entered the block alone, and spent once a commit of its table was written held to it.
   *
   * @param table where the table is, as Delta is given it
   * @param text what the commit is to say of itself
   */
  final private[logstore] class Saying(val table: String, val text: String) {
    private var held = false

    /** Whether a commit of its table in its block was written held to it. */
    def spent: Boolean = held

    /** A commit of its table was written held to it. */
    def spend(): Unit = held = true
  }

  /**
   * A context as a thread is in it: with the base of its commits, what it expects of them and
   * what it holds them to say, where it names them.
   */
  final private case class Entered(
      context: CommitContext,
      base: Option[Base],
      expected: Option[Expectation],
      saying: Option[Saying]
  )

  // Not inheritable, on purpose: see the class.
  private val onThisThread = new ThreadLocal[Entered]

  /** Inside another context, or the same, the one entered applies until `body` ends. */
  private def entered[A](
      context: CommitContext,
      base: Option[Base],
      expected: Option[Expectation],
      saying: Option[Saying]
  )(body: => A): A = {
    val outer = onThisThread.get()
    onThisThread.set(Entered(context, base, expected, saying))
    try body
    finally
      if (outer == null) onThisThread.remove()
      else onThisThread.set(outer)
  }

  /** A context for the run, with nothing counted. One per run, kept for all its writes. */
  def forRun(runId: UUID): CommitContext =
    new CommitContext(Objects.requireNonNull(runId, "a commit context needs its run"), None)

  /**
   * A context for a run that commits under an epoch: its commits are refused once that epoch is
   * not the one in force under its key. The run announces the epoch before it writes
   * (`WriterEpochs.announce`).
   */
  def forRun(runId: UUID, epoch: WriterEpoch): CommitContext =
    new CommitContext(
      Objects.requireNonNull(runId, "a commit context needs its run"),
      Some(Objects.requireNonNull(epoch, "a commit context under an epoch needs the epoch"))
    )

  /**
   * A context for a run that commits under an epoch, and holds its commits to the epochs of
   * other keys as well (ADR-0033 §3): each is refused once any of them is not the one in force
   * under its key. The run announces every one of them before it writes.
   *
   * @param alsoHeldTo an epoch of each other key, and none of the key of `epoch`
   */
  def forRun(runId: UUID, epoch: WriterEpoch, alsoHeldTo: Seq[WriterEpoch]): CommitContext = {
    Objects.requireNonNull(alsoHeldTo, "the other epochs of a commit context")
    val keys = epoch.key +: alsoHeldTo.map(_.key)
    require(keys.distinct.size == keys.size, s"a context is held to one epoch of a key: $keys")
    new CommitContext(
      Objects.requireNonNull(runId, "a commit context needs its run"),
      Some(Objects.requireNonNull(epoch, "a commit context under an epoch needs the epoch")),
      alsoHeldTo.toList
    )
  }

  /** The context the calling thread is in, if any. */
  private[logstore] def current: Option[CommitContext] = Option(onThisThread.get()).map(_.context)

  /** The base of the block that the calling thread is in, if it is in a context with one. */
  private[logstore] def currentBase: Option[Base] = Option(onThisThread.get()).flatMap(_.base)

  /** What the block that the calling thread is in expects of a commit, if it expects a count. */
  private[logstore] def currentExpectation: Option[Expectation] =
    Option(onThisThread.get()).flatMap(_.expected)

  /** What the block that the calling thread is in holds a commit to say of itself, if anything. */
  private[logstore] def currentSaying: Option[Saying] =
    Option(onThisThread.get()).flatMap(_.saying)
}
