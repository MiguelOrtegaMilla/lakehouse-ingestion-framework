package lakehouse.ingestion.it.compaction

import java.time.{Clock, Instant, ZoneOffset}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._
import scala.concurrent.{Await, Future, Promise}
import scala.util.Try

import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{CompactionPoint, FaultHooks, FaultPoint, IngestionService}
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.control.{ControlDatabase, LeasedRun, Leases}
import lakehouse.ingestion.engine.delta.Lake
import lakehouse.ingestion.engine.silver.SilverSequence
import lakehouse.ingestion.it.silver.SilverRunsSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{HeldTasks, TakenAtItsWord, TimeLimitedCells}
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore, SimulatedCrash}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.TestSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the suites of the compaction share (discovery §17, P11.8): a compaction of the engine in
 * this JVM, and another writer at a commit of the one that is looked at.
 *
 * '''The other writer commits at the commit of the one that is looked at''', at a hook of the
 * LogStore, the moment that commit is about to take its version: a run of a source, into Bronze
 * or into Silver, or another compaction. What Delta then says is Delta's own, with nothing of it
 * thrown by a test. It runs in this JVM as another process would, in a session and on a thread
 * of its own; the lock that Delta holds on the log of a table while it commits to it, which two
 * processes do not share, is off for the suite, as in `SilverConflictSpec`.
 */
trait CompactionSuite extends SilverRunsSuite with TimeLimitedCells {
  this: TestSuite with Matchers =>

  override protected def cellTimeLimit: FiniteDuration = 3.minutes

  override protected def sparkConf: Map[String, String] =
    super.sparkConf
      .updated("spark.delta.logStore.file.impl", classOf[HookedLogStore].getName)
      .updated("spark.databricks.delta.commitLock.enabled", "false")
      // A point of wait in the tasks of a job, for the tests that hold a compaction in one.
      .updated(HeldTasks.Setting._1, HeldTasks.Setting._2)

  // A run tries again for a minute: far longer than a conflict that is met once takes.
  override protected def retries: Profile.Retries =
    Profile.Retries(budget = 1.minute, firstBackoff = 200.millis, maxBackoff = 1.second)

  protected val later = anHourAgo.plusSeconds(60)
  protected val laterStill = anHourAgo.plusSeconds(120)

  // ---------------------------------------------------------------------------------------------
  // A compaction, and another writer at a commit
  // ---------------------------------------------------------------------------------------------

  /**
   * The compactions of a process: those of the suite, unless a session of another is given.
   *
   * @param control how the process reaches the control plane: as the suite does, unless the
   *   test gives it another way, one that it breaks
   */
  protected def compactionsOn(
      session: SparkSession = spark,
      attempts: Int = Profile.Compaction.Default.attemptsWithoutLease,
      wait: FiniteDuration = Profile.Compaction.Default.leaseWait,
      hold: FiniteDuration = Profile.Compaction.Default.leaseHold,
      hooks: FaultHooks = FaultHooks.Off,
      leases: LeaseTiming = timing,
      control: ControlDatabase = database
  ): Compactions =
    new Compactions(
      control,
      session,
      lakeRoot,
      leases,
      retries,
      Profile.Compaction(attemptsWithoutLease = attempts, leaseWait = wait, leaseHold = hold),
      hooks
    )

  /** Hooks that do `action` when a compaction reaches `at`, and nothing anywhere else. */
  protected def compactingAt(where: CompactionPoint)(action: RunStart => Unit): FaultHooks =
    new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def compacting(point: CompactionPoint, run: RunStart): Unit =
        if (point == where) action(run)
    }

  protected def compact(
      of: Source,
      layer: Layer,
      quarantine: Boolean = false
  ): Compactions.Outcome =
    compactionsOn().compact(of, versionOf(of), layer, quarantine)

  protected def compacted(outcome: Compactions.Outcome): Compactions.Outcome.Done = outcome match {
    case done: Compactions.Outcome.Done => done
    case other => fail(s"nothing was compacted: $other")
  }

  protected def notCompacted(outcome: Compactions.Outcome): Compactions.Outcome.Failed =
    outcome match {
      case failed: Compactions.Outcome.Failed => failed
      case other => fail(s"the compaction did not fail: $other")
    }

  /** What another process does: in a session of its own, on a thread of its own. */
  protected def elsewhere[T](body: SparkSession => T): T = Await.result(meanwhile(body), 2.minutes)

  /** What another process does while the test goes on: asked for when it is to have ended. */
  protected def meanwhile[T](body: SparkSession => T): Future[T] = {
    val done = Promise[T]()
    val thread = new Thread(() => done.complete(Try(body(spark.newSession()))): Unit)
    thread.setName("another writer")
    thread.setDaemon(true)
    thread.start()
    done.future
  }

  protected def serviceOn(session: SparkSession, at: Instant = Now): IngestionService =
    new IngestionService(
      database,
      connectors,
      session,
      lakeRoot,
      timing,
      retries,
      Clock.fixed(at, ZoneOffset.UTC)
    )

  /** A run of a source into Silver, by another writer. */
  protected def silverElsewhere(of: Source, others: Seq[SourceId] = Nil): IngestionService.Outcome =
    elsewhere { session =>
      serviceOn(session).run(
        SilverSequence.of(of, others, None, session, lakeRoot, database, stagesFrom),
        versionOf(of),
        None
      )
    }

  /** A batch of Bronze of one file of a source, by another writer. */
  protected def bronzeElsewhere(
      of: Source,
      file: String,
      text: String,
      at: Instant
  ): IngestionService.Outcome = {
    drop(of, file, text, at)
    elsewhere(session => serviceOn(session, at.plusSeconds(3600)).run(of, versionOf(of)))
  }

  protected def compactElsewhere(of: Source, layer: Layer): Compactions.Outcome =
    elsewhere(session => compactionsOn(session).compact(of, versionOf(of), layer))

  /** Whether a file is of the log of the table at `uri`. */
  protected def inTheLogOf(uri: String)(file: Path): Boolean =
    file.toUri.getPath.startsWith(new Path(uri).toUri.getPath + "/_delta_log/")

  /**
   * Runs `run` with another writer at its commits: at the moment each of the next `times`
   * commits to `table` is about to take its version, `another` is done, and the commit goes on
   * once it has ended. What it throws is kept, and not thrown into the commit that it is done
   * under.
   *
   * @return what `run` gave, and what each of the others did
   */
  protected def underItsCommits[T, A](table: TableLocation, times: Int = 1)(another: Int => A)(
      run: => T
  ): (T, Seq[Try[A]]) = {
    val met = new AtomicInteger
    val others = ArrayBuffer.empty[Try[A]]
    HookedLogStore.runAt(LogPoint.BeforeInsert, times)(inTheLogOf(table.uri)) { _ =>
      val n = met.incrementAndGet()
      others.synchronized(others += Try(another(n))): Unit
    }
    val outcome =
      try run
      finally HookedLogStore.disarm()
    (outcome, others.toSeq)
  }

  // ---------------------------------------------------------------------------------------------
  // What a table and the control plane have
  // ---------------------------------------------------------------------------------------------

  /** How many files a table has: those of the partition of a source, where one is given. */
  protected def filesOf(table: TableLocation, of: Option[Source] = None): Int = {
    val files = DeltaLog.forTable(spark, table.uri).update().allFiles.collect().toSeq
    of.fold(files)(source =>
      files.filter(_.partitionValues.get(EngineColumns.SourceId).contains(source.id.value))
    ).size
  }

  /** The commits of a table, the first of its log first: the version, the operation, what it says. */
  protected def commitsOf(table: TableLocation): Seq[(Long, String, Option[String])] = {
    val log = DeltaLog.forTable(spark, table.uri)
    log.update(): Unit
    log.history
      .getHistory(None)
      .map(commit => (commit.version.value, commit.operation, commit.userMetadata))
      .sortBy(_._1)
  }

  protected def compactionsIn(table: TableLocation): Seq[(Long, Option[String])] =
    commitsOf(table).collect { case (version, "OPTIMIZE", said) => version -> said }

  /** The lease of the compaction of a table, as a compaction names it. */
  protected def leaseOf(table: TableLocation): LeaseKey =
    LeaseKey
      .compaction(new Lake(lakeRoot, spark.sessionState.newHadoopConf()).keyOf(table))
      .value

  protected def holderOf(table: TableLocation): Option[RunId] =
    database.run(Leases.find(_, leaseOf(table))).flatMap(_.holder).map(_.run)

  /** The lease of the runs of a source into Silver. */
  protected def silverKey(of: Source): LeaseKey = LeaseKey.of(of.id, Layer.Silver)

  /** A run of a source into Silver that holds its lease: one in the middle of its batch. */
  protected def inFlight(of: Source): LeasedRun =
    LeasedRun
      .open(database, starting(of, Layer.Silver), versionOf(of), timing, TakenAtItsWord)
      .value

  protected def eventually(what: String, within: FiniteDuration = 60.seconds)(
      condition: => Boolean
  ): Unit = {
    val deadline = System.nanoTime() + within.toNanos
    while (!condition && System.nanoTime() < deadline) Thread.sleep(25)
    withClue(s"$what: ")(condition shouldBe true): Unit
  }

  /** The lease of a key runs out, as that of a run that was frozen past it, or that died. */
  protected def runsOut(key: LeaseKey): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
        "WHERE lease_key = ?",
      key.value
    ) shouldBe 1: Unit
  }

  /** The mark that a compaction waits with on the lease of `key` runs out, as one not renewed. */
  protected def markRunsOut(key: LeaseKey): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET waiting_until = now() - interval '1 second' " +
        "WHERE lease_key = ? AND waiting_run_id IS NOT NULL",
      key.value
    ) shouldBe 1: Unit
  }

  /**
   * A compaction of `table`, the table of `of` in `layer`, that takes its lease and dies before
   * it looks at the table: its run stays running, and its lease runs out. It takes over the
   * lease of a compaction that let it run out, and ends that one as abandoned.
   */
  protected def diesBeforeItLooks(of: Source, layer: Layer, table: TableLocation): RunId = {
    val start = starting(of, layer).copy(
      kind = RunKind.Compact,
      compacts = Some(CompactedTable(SourceLayer.table(of, layer).value, leaseOf(table)))
    )
    LeasedRun.open(database, start, versionOf(of), timing, TakenAtItsWord).value.close()
    runsOut(leaseOf(table))
    start.id
  }

  /**
   * A compaction that dies at a point of its commit to `table`, as a process that is killed
   * there: nothing after it runs, its run stays running, and its lease of the table runs out.
   *
   * @return the run that died
   */
  protected def diesAtItsCommit(point: LogPoint, table: TableLocation)(
      compaction: => Compactions.Outcome
  ): RunId = {
    HookedLogStore.crashAt(point)(inTheLogOf(table.uri))
    try intercept[SimulatedCrash](compaction).point shouldBe point
    finally HookedLogStore.disarm()
    val dead = holderOf(table).value
    runOf(dead).status shouldBe RunStatus.Running
    runsOut(leaseOf(table))
    dead
  }

  /**
   * What the control plane says that a compaction that ended with no commit said had committed
   * (`control.compaction_found`): the run that looked for its commit, and what it found, or
   * that it found none; nothing, while nobody has looked.
   */
  protected def foundOf(run: RunId): Option[Found] = database
    .run { c =>
      query(
        c,
        "SELECT found_by_run::text, (compacted IS NOT NULL)::text, compacted ->> 'whole', " +
          "compacted ->> 'under_leases', compacted #>> '{commit,version}', " +
          "compacted #>> '{commit,files_removed}', compacted #>> '{commit,files_added}' " +
          "FROM control.compaction_found WHERE run_id = ?",
        run.uuid
      )
    }
    .headOption
    .map { row =>
      Found(
        by = row.head,
        committed = Option.when(row(1) == "true") {
          Compaction(
            whole = row(2).toBoolean,
            underLeases = row(3).toBoolean,
            commit = None
          ) -> ((row(4).toLong, row(5).toLong, row(6).toLong))
        }
      )
    }

  /** A source of files with a table of Silver, and its first two batches there: two files. */
  protected def twoFilesInSilver(silverTable: Option[String] = None): Source = {
    val ours = orders(silverTable = silverTable)
    toBronze(ours, "a1.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(ours))
    toBronze(ours, "a2.csv", "id,amount\n3,30\n", later)
    ingested(toSilver(ours))
    filesOf(silver(ours), Some(ours)) shouldBe 2
    ours
  }

  protected def amountsOf(of: Source): Seq[(String, String)] =
    silverRows(of).map(row => row._1 -> row._2)
}

/**
 * What was found of a compaction that ended with no commit said: one that died, or that failed.
 *
 * @param by the run that looked for its commit
 * @param committed how it compacted, with the version, the files taken away and the files added
 *   of its commit; none, if it had committed nothing
 */
final case class Found(by: String, committed: Option[(Compaction, (Long, Long, Long))])
