package lakehouse.ingestion.it.vacuum

import java.net.URI
import java.nio.file.{Files, Path, Paths}
import java.nio.file.attribute.FileTime
import java.time.Instant

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, VacuumPoint}
import lakehouse.ingestion.engine.control.{ControlDatabase, LeasedRun}
import lakehouse.ingestion.engine.delta.{
  DeltaTableTransactions,
  KernelSequenceStates,
  SequenceStates,
  StateSaver
}
import lakehouse.ingestion.engine.vacuum.Vacuums
import lakehouse.ingestion.it.compaction.CompactionSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.TakenAtItsWord
import lakehouse.ingestion.logstore.{
  CommitContext,
  FaultPoint => LogPoint,
  HookedLogStore,
  SimulatedCrash
}
import org.apache.spark.sql.SparkSession
import org.scalatest.TestSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the suites of the vacuum share (discovery §17, P12.3): a vacuum of the engine in this
 * JVM, on the tables that the suites of the compaction make, and a table that keeps its files
 * for seconds, so that what it has no longer is old enough to delete within a test.
 *
 * '''No test waits for a time by sleeping through it.''' What a table is to have deleted is
 * asked of Delta itself, with a `VACUUM` that deletes nothing (`wouldDelete`), until it says
 * that it is; and how long a run has been in flight is asked of the control plane, by its clock.
 */
trait VacuumSuite extends CompactionSuite {
  this: TestSuite with Matchers =>

  /** For how long a table of these suites keeps a file that it has no longer. */
  protected val Keeps: FiniteDuration = 3.seconds

  /** The margin of the guard of a vacuum of these suites: below what its tables keep. */
  protected val Margin: FiniteDuration = 2.seconds

  /**
   * The vacuums of a process: those of the suite, unless a session of another is given.
   *
   * @param control how the process reaches the control plane: as the suite does, unless the
   *   test gives it another way, one that it breaks
   */
  protected def vacuumsOn(
      session: SparkSession = spark,
      margin: FiniteDuration = Margin,
      hooks: FaultHooks = FaultHooks.Off,
      leases: LeaseTiming = timing,
      control: ControlDatabase = database,
      tries: Profile.Retries = retries,
      statesOf: (SparkSession, DeltaTableTransactions) => SequenceStates =
        new KernelSequenceStates(_, _)
  ): Vacuums =
    new Vacuums(control, session, lakeRoot, leases, tries, Profile.Vacuum(margin), hooks, statesOf)

  /** Hooks that do `action` when a vacuum reaches `where`, and nothing anywhere else. */
  protected def vacuumingAt(where: VacuumPoint)(action: RunStart => Unit): FaultHooks =
    new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def vacuuming(point: VacuumPoint, run: RunStart): Unit =
        if (point == where) action(run)
    }

  protected def vacuum(
      of: Source,
      layer: Layer,
      quarantine: Boolean = false,
      others: Seq[SourceId] = Nil
  ): Vacuums.Outcome =
    vacuumsOn().vacuum(of, versionOf(of), layer, quarantine, others)

  protected def vacuumed(outcome: Vacuums.Outcome): Vacuums.Outcome.Done = outcome match {
    case done: Vacuums.Outcome.Done => done
    case other => fail(s"nothing was vacuumed: $other")
  }

  protected def notVacuumed(outcome: Vacuums.Outcome): Vacuums.Outcome.Failed = outcome match {
    case failed: Vacuums.Outcome.Failed => failed
    case other => fail(s"the vacuum did not fail: $other")
  }

  protected def keptBack(outcome: Vacuums.Outcome): Vacuums.Outcome.KeptBack = outcome match {
    case kept: Vacuums.Outcome.KeptBack => kept
    case other => fail(s"the vacuum was not kept from deleting: $other")
  }

  protected def vacuumElsewhere(of: Source, layer: Layer): Vacuums.Outcome =
    elsewhere(session => vacuumsOn(session).vacuum(of, versionOf(of), layer))

  // ---------------------------------------------------------------------------------------------
  // A table, and what it has no longer
  // ---------------------------------------------------------------------------------------------

  /**
   * Has a table keep a file that it has no longer for `time`, as whoever owns the table says
   * it: the engine sets it for no table, and goes by what the table says.
   */
  protected def keeps(table: TableLocation, time: FiniteDuration = Keeps): Unit =
    spark.sql(
      s"ALTER TABLE delta.`${table.uri}` SET TBLPROPERTIES " +
        s"('delta.deletedFileRetentionDuration' = 'interval ${time.toSeconds} seconds')"
    ): Unit

  /**
   * A source of files whose table of Bronze keeps its files for seconds, with three batches
   * that a compaction wrote again as one file: the table has three files no longer.
   */
  protected def compactedInBronze(): Source = {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    keeps(bronze(orders))
    compacted(compact(orders, Layer.Bronze)).compaction.value.commit.value.filesRemoved shouldBe 3
    dataFilesIn(bronze(orders)) should have size 4
    orders
  }

  /**
   * How many files a `VACUUM` of the table would delete now, as Delta says it with one that
   * deletes nothing and writes nothing (`DeltaVacuumContractSpec`), in a session of its own
   * that lists the table in few tasks.
   */
  protected def wouldDelete(table: TableLocation): Long = {
    val own = spark.newSession()
    own.conf.set(
      "spark.sql.sources.parallelPartitionDiscovery.parallelism",
      spark.sparkContext.defaultParallelism.toString
    )
    own.sql(s"VACUUM delta.`${table.uri}` DRY RUN").count()
  }

  /** Waits until a `VACUUM` of the table would delete `files`: until they are old enough. */
  protected def oldEnough(table: TableLocation, files: Long): Unit =
    eventually(s"a VACUUM of ${table.uri} would delete $files files")(wouldDelete(table) == files)

  protected def directoryOf(table: TableLocation): Path = Paths.get(URI.create(table.uri))

  /** The files of data that the directory of a table holds, whether a commit names them or not. */
  protected def dataFilesIn(table: TableLocation): Seq[Path] =
    Using.resource(Files.walk(directoryOf(table))) { all =>
      all
        .iterator()
        .asScala
        .filter(Files.isRegularFile(_))
        .filter(_.getFileName.toString.endsWith(".parquet"))
        .filterNot(_.toString.contains("_delta_log"))
        .toVector
        .sorted
    }

  /**
   * A file of data in the directory of a table that no commit names, as a write that died
   * before its commit leaves it, written at `at` as the storage says it.
   */
  protected def stray(table: TableLocation, name: String, at: Instant): Path = {
    val file = directoryOf(table).resolve(s"part-00000-$name.c000.snappy.parquet")
    Files.write(file, Array.fill[Byte](64)(1))
    Files.setLastModifiedTime(file, FileTime.from(at))
    file
  }

  /**
   * As `underItsCommits`, at the commits of the `VACUUM` of a vacuum of `table`: the commit
   * that saves the states of the table, where one is not saved, comes before them (ADR-0037
   * §2), and is let by.
   */
  protected def underItsVacuum[T, A](table: TableLocation)(another: Int => A)(
      run: => T
  ): (T, Seq[Try[A]]) = {
    val before = statesToSaveIn(table)
    val met = new java.util.concurrent.atomic.AtomicInteger
    val others = scala.collection.mutable.ArrayBuffer.empty[Try[A]]
    HookedLogStore.runAt(LogPoint.BeforeInsert, before + 1)(inTheLogOf(table.uri)) { _ =>
      val n = met.incrementAndGet() - before
      if (n >= 1) others.synchronized(others += Try(another(n))): Unit
    }
    val outcome =
      try run
      finally HookedLogStore.disarm()
    (outcome, others.toSeq)
  }

  /**
   * Has `action` done once the commit of the start of a vacuum of `table` is published: the
   * second commit of the vacuum where it saves the states of the table first, and the first
   * where it has none to save. Whoever arms it disarms it.
   */
  protected def onceItsStartIsPublished(table: TableLocation)(action: => Unit): Unit = {
    val nth = 1 + statesToSaveIn(table)
    val met = new java.util.concurrent.atomic.AtomicInteger
    HookedLogStore.runAt(LogPoint.AfterPublish, nth)(inTheLogOf(table.uri)) { _ =>
      if (met.incrementAndGet() == nth) action
    }
  }

  /**
   * The state of the sequence of a source in Bronze saved in its table, as a run of the source
   * that found nothing to plan saves it (ADR-0037 §2): a vacuum of the table then has none to
   * save, and makes the two commits of its `VACUUM` and no other. For a case that is about
   * what Delta does between those two: the commit of Delta that follows one that says a state
   * runs a job of its own once it is published, which is not what such a case holds.
   */
  protected def stateSaved(of: Source): Unit = {
    val run = LeasedRun
      .open(database, starting(of, Layer.Bronze), versionOf(of), timing, TakenAtItsWord)
      .value
    val tables = new DeltaTableTransactions(spark)
    val table = bronze(of)
    new StateSaver(database, tables, new KernelSequenceStates(spark, tables)).save(
      run.start.id,
      of.targets.bronze.table,
      table,
      CommitContext.forRun(run.start.id.uuid)
    ) should not be empty
    run.finish(RunEnd.Succeeded(RunCounts.Nothing)) shouldBe true
    statesToSaveIn(table) shouldBe 0: Unit
  }

  /**
   * How many commits a vacuum of a table makes before those of its `VACUUM`: one, where the
   * table has a sequence whose state it has not saved under its last batch (ADR-0037 §2), and
   * none where it has none, as the quarantine of a source.
   */
  protected def statesToSaveIn(table: TableLocation): Int = {
    val tables = new DeltaTableTransactions(spark)
    val states = new KernelSequenceStates(spark, tables)
    val unsaved =
      tables.written(table).filter(_.keepsStates).toSeq.flatMap(_.sequences).exists { last =>
        states.read(table, last.sequence) match {
          case _: SequenceStates.Read.InItsCommit => true
          case _ => false
        }
      }
    if (unsaved) 1 else 0
  }

  /** The commits of the vacuums of a table: the version, the operation, what it says. */
  protected def vacuumsIn(table: TableLocation): Seq[(Long, String, Option[String])] =
    commitsOf(table).filter(_._2.startsWith("VACUUM"))

  /** What the two commits of a vacuum of a source say of themselves. */
  protected def saidBy(run: RunId, of: Source, layer: Layer): Option[String] =
    Some(
      lakehouse.ingestion.engine.delta.CommitMetadata
        .vacuum(run, of.id, TxnAppId.of(of.id, layer))
    )

  // ---------------------------------------------------------------------------------------------
  // What the control plane has
  // ---------------------------------------------------------------------------------------------

  /** Waits until the control plane has had a run for `time`, by its own clock. */
  protected def inFlightFor(run: RunId, time: FiniteDuration): Unit =
    eventually(s"the run $run has been in flight for $time") {
      database.run { c =>
        query(
          c,
          "SELECT (started_at < now() - (? * interval '1 millisecond'))::text " +
            "FROM control.ingestion_run WHERE run_id = ?",
          java.lang.Long.valueOf(time.toMillis),
          run.uuid
        )
      } == Seq(Seq("true"))
    }

  /**
   * What the control plane says that a vacuum that ended with no end said had done
   * (`control.vacuum_found`): the run that looked for its commits, and what they say, or that
   * it found none; nothing, while nobody has looked.
   */
  protected def vacuumFoundOf(run: RunId): Option[(RunId, Option[FoundCommits])] = database
    .run { c =>
      query(
        c,
        "SELECT found_by_run::text, (vacuumed IS NOT NULL)::text, " +
          "vacuumed #>> '{start,files_to_delete}', vacuumed #>> '{end,files_deleted}', " +
          "vacuumed #>> '{end,completed}', jsonb_exists(vacuumed, 'horizon_ms')::text " +
          "FROM control.vacuum_found WHERE run_id = ?",
        run.uuid
      )
    }
    .headOption
    .map { row =>
      RunId.of(java.util.UUID.fromString(row.head)).value -> Option.when(row(1) == "true") {
        row(5) shouldBe "false"
        FoundCommits(row(2).toLong, Option(row(3)).map(_.toLong), Option(row(4)).map(_.toBoolean))
      }
    }

  /**
   * A vacuum that dies at a point of one of its two commits to `table`, as a process that is
   * killed there: nothing after it runs, its run stays running, and its lease of the table runs
   * out.
   *
   * @param commit which of its commits: the first, of its start, or the second, of its end
   * @return the run that died
   */
  protected def diesAtCommit(commit: Int, point: LogPoint, table: TableLocation)(
      vacuum: => Vacuums.Outcome
  ): RunId = {
    // The commit that saves the states of the table, where one is not saved, comes before
    // the two of its VACUUM (ADR-0037 §2), and is not one of them.
    val nth = commit + statesToSaveIn(table)
    val met = new java.util.concurrent.atomic.AtomicInteger
    HookedLogStore.runAt(point, nth)(inTheLogOf(table.uri)) { _ =>
      if (met.incrementAndGet() == nth) throw new SimulatedCrash(point)
    }
    try intercept[SimulatedCrash](vacuum).point shouldBe point
    finally HookedLogStore.disarm()
    val dead = holderOf(table).value
    runOf(dead).status shouldBe RunStatus.Running
    runsOut(leaseOf(table))
    dead
  }
}

/**
 * What the commits of a vacuum that ended with no end said say, as the control plane has what
 * was found of it.
 *
 * @param toDelete the files that the commit of its start says that it was to delete
 * @param deleted the files that the commit of its end says that it deleted, where it made one
 * @param completed whether that commit says that it completed
 */
final case class FoundCommits(toDelete: Long, deleted: Option[Long], completed: Option[Boolean])
