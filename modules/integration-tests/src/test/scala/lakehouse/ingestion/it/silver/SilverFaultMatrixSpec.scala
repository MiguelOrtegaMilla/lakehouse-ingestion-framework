package lakehouse.ingestion.it.silver

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{ConnectorKind, EngineColumns, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.SilverSequence
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.ingestion.JdbcIngestionSuite
import lakehouse.ingestion.it.ingestion.RecoveryOracle.{
  recoveryAt,
  recoveryInside,
  LogTable,
  Recovery
}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{Died, TimeLimitedCells}
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore, SimulatedCrash}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The matrix of faults of a run into Silver, in one JVM (discovery §17, P10.11): each fault point
 * of the engine that such a run reaches, for each kind of batch of Silver, with a fault there,
 * and the run after it. A cell is a kind, a point and a fault, and a test of its own, on a
 * source of its own; each ends with the ledger of the source, in Bronze and in Silver, which
 * finds what the cell does not ask. It is to Silver what `FaultMatrixSpec` is to Bronze, and
 * what a cell expects is said once, by the same oracle (`RecoveryOracle`): the table of Silver
 * says what the run that takes the lease of another does with the batch that it left.
 *
 * '''The kinds''' are the plans of a batch of Silver, and the ways in which each is written
 * (ADR-0028 §2, §8, §9): a rebuild of the table that one source writes, which overwrites the
 * whole table; a rebuild in a table of two sources, which overwrites the rows of its own; a
 * range, which is a `MERGE` of the changes of Bronze; and a reconciliation of the deletes of a
 * table of a database, a `MERGE` of its marks. Each rebuild and the range set a row apart, so
 * that their batch commits to the quarantine of Silver before its table.
 *
 * '''A reconciliation has two runs that may come after it''', and is two kinds. The next
 * reconciliation finishes it: not written, it reads the keys of the source again, as they are by
 * then, and written, it is committed as it was. A run into Silver reads what Bronze has, and no
 * key of the source: it commits a reconciliation that is written, and gives up one that is not
 * (`LeftToItsKind`), which the next reconciliation then makes under the next number.
 *
 * '''The columns.''' A run that dies at the point. While its batch is left, the source goes
 * on, Bronze takes a batch more, or the table of the database loses a row: a batch that is run
 * again reads what it was planned to read of Bronze, and a reconciliation the keys that there
 * are by then, which is the one thing here that a rolled forward batch and one run again differ
 * in. A run whose lease is taken over at the point, by the run after it, on the thread of the
 * run that lost it, which then goes on and commits nothing: its write is of a batch that the
 * table has by then, which Delta skips, and its commit to the control plane is refused. Where
 * a run into Silver takes the lease of a reconciliation that is not written and gives it up, no
 * table has the batch, and the epoch that the run that took the lease announced refuses the
 * marks of the other at the LogStore, alone. And a run that dies inside a commit, at each point
 * of the LogStore: to its table of Silver, for every kind; to its quarantine; and to each of the
 * two commits of the rebuild that gives its table another partitioning, the one that writes
 * every row again and the one of its rows (ADR-0028 §9).
 *
 * The lease of a run that died is made to run out in the database, as in `FaultMatrixSpec`.
 */
final class SilverFaultMatrixSpec
    extends AnyFunSuite
    with Matchers
    with JdbcIngestionSuite
    with SilverRunsSuite
    with TimeLimitedCells {

  import SilverFaultMatrixSpec._

  override protected def cellTimeLimit: FiniteDuration = 2.minutes

  // Each cell ends with the ledger of its source, in both layers.
  override protected def asksTheLedgerItself: Boolean = true

  // `PostgresLogStore`, behind hooks that stop a commit at a point of the LogStore: the cells of a
  // run that dies inside a commit arm them, and the others go through it untouched.
  override protected def sparkConf: Map[String, String] =
    super.sparkConf.updated("spark.delta.logStore.file.impl", classOf[HookedLogStore].getName)

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "the matrix of faults").value

  // ---------------------------------------------------------------------------------------------
  // A cell: a source of one kind, made ready for the run that the cell is about
  // ---------------------------------------------------------------------------------------------

  /**
   * A source of one kind, with the run that a cell is about still to come.
   *
   * @param seq the number of the batch of Silver that the run plans
   * @param attempt the run, with hooks
   * @param after the run after it, as an orchestrator starts it
   * @param goesOn what the source does while the batch is left
   * @param rows what Silver has of the source once the batch is finished, by how it was
   *   finished and whether the source went on meanwhile
   * @param settle the run after the batch is finished, which takes what the source went on with
   * @param settled what Silver has of the source after it
   * @param apart how many rows of the source its quarantine of Silver has
   * @param others what else holds once the batch is finished
   */
  final private class Cell(
      val source: Source,
      val seq: Long,
      attempt: FaultHooks => Outcome,
      after: () => Outcome,
      val goesOn: () => Unit,
      val rows: (Finish, Boolean) => Seq[Row],
      val settle: () => Outcome,
      val settled: Seq[Row],
      val value: String,
      val apart: Long,
      val others: () => Unit = () => ()
  ) {
    val batch: BatchId = BatchId(app(source), BatchSeq.of(seq).value)
    val lease: LeaseKey = LeaseKey.of(source.id, Layer.Silver)

    def run(hooks: FaultHooks): Outcome = attempt(hooks)
    def next(): Outcome = after()
  }

  /** A source of files whose `amount` is a number in Silver, and that lets half its rows be set apart. */
  private def typed(silverTable: Option[String] = None): Source =
    orders(
      columns = "amount: { silver: { type: int } }",
      rejected = "0.5",
      silverTable = silverTable
    )

  private val later = anHourAgo.plusSeconds(60)

  /** A batch of Bronze more, of one row that no batch of the cell has. */
  private def oneMore(of: Source): Unit = toBronze(of, "z.csv", "id,amount\n9,90\n", later): Unit

  private def cellOf(kind: Kind): Cell = kind match {
    case Kind.Whole =>
      val of = typed()
      toBronze(of, "a.csv", "id,amount\n1,10\n2,20\n3,many\n")
      val had = Seq(("1", "10", false), ("2", "20", false))
      new Cell(
        of,
        seq = 1,
        toSilver(of, None, _),
        () => toSilver(of),
        () => oneMore(of),
        (_, _) => had,
        () => toSilver(of),
        had :+ (("9", "90", false)),
        "amount",
        apart = 1
      )

    case Kind.Shared =>
      val theirs = typed()
      val table = Some(theirs.targets.silver.value.table.value)
      val of = typed(silverTable = table)
      toBronze(theirs, "t.csv", "id,amount\n7,70\n")
      ingested(toSilver(theirs, others = Seq(of.id)))
      toBronze(of, "a.csv", "id,amount\n1,10\n2,20\n3,many\n")
      val had = Seq(("1", "10", false), ("2", "20", false))
      val mine = Seq(theirs.id)
      new Cell(
        of,
        seq = 1,
        toSilver(of, None, _, mine),
        () => toSilver(of, others = mine),
        () => oneMore(of),
        (_, _) => had,
        () => toSilver(of, others = mine),
        had :+ (("9", "90", false)),
        "amount",
        apart = 1,
        // The rows of the other source are as they were, whatever became of the batch.
        others = () => (rowsOf(theirs, "amount") shouldBe Seq(("7", "70", false))): Unit
      )

    case Kind.Range =>
      val of = typed()
      toBronze(of, "a.csv", "id,amount\n1,10\n2,20\n")
      ingested(toSilver(of))
      toBronze(of, "b.csv", "id,amount\n1,11\n3,30\n4,many\n", later)
      val had = Seq(("1", "11", false), ("2", "20", false), ("3", "30", false))
      new Cell(
        of,
        seq = 2,
        toSilver(of, None, _),
        () => toSilver(of),
        () => toBronze(of, "z.csv", "id,amount\n9,90\n", later.plusSeconds(60)): Unit,
        (_, _) => had,
        () => toSilver(of),
        had :+ (("9", "90", false)),
        "amount",
        apart = 1
      )

    case Kind.Reconciled | Kind.ReconciledBeforeARun =>
      val name = s"matrix_${tables.incrementAndGet()}"
      asOwner { c =>
        execute(
          c,
          s"CREATE TABLE $name (id int PRIMARY KEY, name text, updated_at timestamptz NOT NULL)"
        )
        Seq(1 -> "a", 2 -> "b", 3 -> "c").foreach { case (id, value) =>
          execute(c, s"INSERT INTO $name VALUES ($id, '$value', now() - interval '1 hour')")
        }
      }
      val of = reconciledByItsKeys(name)
      ingested(launch(of, reading()))
      ingested(toSilver(of))
      asOwner(execute(_, s"DELETE FROM $name WHERE id = 2"))
      def has(second: Boolean, third: Boolean) =
        Seq(("1", "a", false), ("2", "b", second), ("3", "c", third))
      new Cell(
        of,
        seq = 2,
        reconcile(of, _),
        if (kind == Kind.Reconciled) () => reconcile(of) else () => toSilver(of),
        // The source loses a row more: a reconciliation that reads its keys again finds it gone.
        () => asOwner(execute(_, s"DELETE FROM $name WHERE id = 3")),
        {
          case (Finish.Replayed, wentOn) => has(second = true, third = wentOn)
          case (Finish.RolledForward, _) => has(second = true, third = false)
          case (Finish.LeftToItsKind, _) => has(second = false, third = false)
        },
        () => reconcile(of),
        has(second = true, third = true),
        "name",
        apart = 0
      )
  }

  private val tables = new java.util.concurrent.atomic.AtomicInteger(0)

  /** A source that loads a table of `sales` by its watermark, whose deletes are found by its keys. */
  private def reconciledByItsKeys(table: String): Source = {
    val id = newSourceId().value
    val path = id.replace('.', '/')
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector:
           |  type: jdbc
           |  connection:
           |    url: "${pg.jdbcUrl("sales")}"
           |    user: sales_ro
           |    password: { secretRef: "env:SALES_RO_PASSWORD" }
           |    tls: { mode: disable }
           |  table: public.$table
           |load: { mode: incremental, watermark: { column: updated_at, safety_margin: 60s } }
           |keys: [id]
           |deletes: { strategy: key_reconciliation }
           |targets:
           |  bronze: { table: bronze/$path }
           |  silver: { table: silver/$path, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
  }

  /** One run of a reconciliation of the deletes of the source. */
  private def reconcile(of: Source, hooks: FaultHooks = FaultHooks.Off): Outcome =
    reading(hooks).reconcile(
      SilverSequence
        .reconciling(of, Nil, None, spark, lakeRoot, database, stagesFrom, connectors.bind(of)),
      versionOf(of)
    )

  // ---------------------------------------------------------------------------------------------
  // What a cell asks
  // ---------------------------------------------------------------------------------------------

  /** The rows of Silver of a source: its key, a value of it, and whether the row is marked. */
  private def rowsOf(of: Source, value: String): Seq[Row] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value)
      .select(col("id").cast("string"), col(value).cast("string"), col(EngineColumns.IsDeleted))
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getString(1), row.getBoolean(2)))
      .sorted

  private def quarantined(of: Source): Long =
    if (!isThere(silverQuarantine(of))) 0L
    else spark.read.format("delta").load(silverQuarantine(of).uri).count()

  /**
   * The commit of a reconciliation says the clock of the source that its batch has in the
   * control plane (ADR-0028 §8), whichever run wrote it and whichever committed it: asked of the
   * last commit of the table, where the last batch committed is a reconciliation.
   */
  private def saysItsClock(of: Source): Unit = {
    val committed =
      statuses(of).filter(_._2 == "COMMITTED").lastOption.map(last => batch(of, last._1))
    committed.filter(_.kind == RunKind.Reconcile).foreach { record =>
      val log = DeltaLog.forTable(spark, silver(of).uri)
      val said = log
        .getChanges(log.update().version)
        .toSeq
        .flatMap(_._2)
        .collectFirst { case info: CommitInfo => info.userMetadata }
        .flatten
        .value
      (said should include(s""""source_clock":"${record.sourceClock.value}"""")): Unit
    }
  }

  /** The lease runs out in the database now, whatever its holder believes of it. */
  private def runOut(lease: LeaseKey): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET expires_at = now() - interval '1 second' WHERE lease_key = ?",
      lease.value
    ) shouldBe 1: Unit
  }

  private def rolledForward(outcome: Outcome): Outcome.RolledForward = outcome match {
    case done: Outcome.RolledForward => done
    case other => fail(s"no batch was rolled forward: $other")
  }

  private def leftToItsKind(outcome: Outcome): Outcome.LeftToItsKind = outcome match {
    case left: Outcome.LeftToItsKind => left
    case other => fail(s"no batch was left to its kind: $other")
  }

  /**
   * The run ended as one that lost its lease: a failure that passes, which says so.
   *
   * @return what it said
   */
  private def lostTheLease(outcome: Outcome, lease: LeaseKey): String = outcome match {
    case Outcome.Failed(_, failure, message) =>
      failure shouldBe FailureClass.Transient
      message should include(s"lost the lease of $lease")
      message
    case other => fail(s"the run did not lose its lease: $other")
  }

  private def epochOf(run: RunId): Long = runOf(run).epoch.value.value

  /**
   * The batch that `left` planned was finished by `next` as the oracle says, under its number,
   * and `left` ends as `ABANDONED`: the run that took its lease over said so. Silver then has
   * the rows of the cell.
   */
  private def assertFinished(
      cell: Cell,
      finish: Finish,
      left: RunId,
      next: Outcome,
      wentOn: Boolean
  ): Unit = {
    val finished = finish match {
      case Finish.Replayed => ingested(next).batch
      case Finish.RolledForward => rolledForward(next).batch
      case Finish.LeftToItsKind => leftToItsKind(next).batch
    }
    finished shouldBe cell.batch
    runOf(left).status shouldBe RunStatus.Abandoned
    runOf(next.run).status shouldBe RunStatus.Succeeded
    val record = batchOf(cell.batch)
    record.plannedBy shouldBe left
    val before = (1L until cell.seq).map(_ -> "COMMITTED")
    finish match {
      case Finish.LeftToItsKind =>
        record.abandoned.value.by shouldBe Some(next.run)
        statuses(cell.source) shouldBe before :+ (cell.seq -> "ABANDONED")
      case Finish.Replayed | Finish.RolledForward =>
        record.committedBy shouldBe Some(next.run)
        // Under its number, and no other: the sequence has no batch after it, nor one given up.
        statuses(cell.source) shouldBe before :+ (cell.seq -> "COMMITTED")
    }
    holderOfSilver(cell.source) shouldBe None
    rowsOf(cell.source, cell.value) shouldBe cell.rows(finish, wentOn)
    quarantined(cell.source) shouldBe cell.apart
    saysItsClock(cell.source)
    cell.others()
    assertLedger(cell.source)
  }

  /**
   * The run after the batch is finished takes what the source went on with, under the next
   * number: the batch of Bronze that came meanwhile, or the keys that the source has by then.
   */
  private def assertSettled(cell: Cell): Unit = {
    val last = statuses(cell.source).last._1
    ingested(cell.settle()).batch.seq.value shouldBe last + 1
    rowsOf(cell.source, cell.value) shouldBe cell.settled
    quarantined(cell.source) shouldBe cell.apart
    saysItsClock(cell.source)
    cell.others()
    assertLedger(cell.source)
  }

  // ---------------------------------------------------------------------------------------------
  // The matrix
  // ---------------------------------------------------------------------------------------------

  Kind.All.foreach { kind =>
    test(
      s"${kind.name}: a run reaches the ${kind.points.size} fault points of its column, in order"
    ) {
      val cell = cellOf(kind)
      val seen = ArrayBuffer.empty[FaultPoint]
      val hooks: FaultHooks = (point, _) => { seen += point; () }

      ingested(cell.run(hooks)).batch shouldBe cell.batch

      seen.toSeq shouldBe kind.points
      rowsOf(cell.source, cell.value) shouldBe cell.rows(Finish.Replayed, false)
      assertLedger(cell.source)
    }
  }

  // A run that dies at the point: the source goes on, and the next run takes the lease over and
  // finishes the batch.
  for (kind <- Kind.All; point <- kind.points) {
    val finish = finishAt(kind, recoveryAt(point))
    test(s"${kind.name}: a run that dies at $point ${finish.left}") {
      val cell = cellOf(kind)

      intercept[Died](cell.run(hookAt(point)(_ => throw new Died)))

      // As a process that died leaves it: its run running, its lease held, its batch planned.
      val dead = holderOfSilver(cell.source).value
      runOf(dead).status shouldBe RunStatus.Running
      batchOf(cell.batch).status shouldBe BatchStatus.Planned
      batchOf(cell.batch).plannedBy shouldBe dead

      cell.goesOn()
      runOut(cell.lease)
      assertFinished(cell, finish, dead, cell.next(), wentOn = true)
      assertSettled(cell)
    }
  }

  // A run whose lease is taken over at the point, by the next, which finishes its batch: the
  // one that lost it goes on until it finds so, and commits nothing.
  for (kind <- Kind.All; point <- kind.points) {
    val finish = finishAt(kind, recoveryAt(point))
    test(s"${kind.name}: a run whose lease is taken over at $point stops, and ${finish.taker}") {
      val cell = cellOf(kind)
      var taker = Option.empty[Outcome]

      val taken = cell.run(hookAt(point) { _ =>
        runOut(cell.lease)
        taker = Some(cell.next())
      })

      val said = lostTheLease(taken, cell.lease)
      if (finish == Finish.LeftToItsKind) {
        // The run that lost its lease went on to mark what it read, and no table has the batch,
        // which the other gave up: the LogStore refused its commit, for its epoch.
        withClue(s"the commits of ${cell.batch.app} in the table of Silver: ") {
          delta.lastVersion(silver(cell.source), cell.batch.app).filter(_ >= cell.seq) shouldBe None
        }
        said should include(s"the writer commits under epoch ${epochOf(taken.run)} of")
        said should include(s"the epoch in force is ${epochOf(taker.value.run)}")
      }
      assertFinished(cell, finish, taken.run, taker.value, wentOn = false)
      // The source goes on once the batch is finished, and the next run takes it.
      cell.goesOn()
      assertSettled(cell)
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A run that dies inside a commit, at a point of the LogStore
  // ---------------------------------------------------------------------------------------------

  /** Whether a file is of the log of the table at `uri`. */
  private def inTheLogOf(uri: String)(file: Path): Boolean =
    file.toUri.getPath.startsWith(new Path(uri).toUri.getPath + "/_delta_log/")

  /** Whether a file is the commit of a version of the table at `uri`. */
  private def theCommit(uri: String, version: Long)(file: Path): Boolean =
    inTheLogOf(uri)(file) && file.getName == f"$version%020d.json"

  /** The run of a cell, which dies at `point` of the first commit that `of` says. */
  private def diesInside(cell: Cell, point: LogPoint)(of: Path => Boolean): RunId = {
    HookedLogStore.crashAt(point)(of)
    try intercept[SimulatedCrash](cell.run(FaultHooks.Off)).point shouldBe point
    finally HookedLogStore.disarm()

    // As a process that died leaves it: its run running, its lease held, its batch planned.
    val dead = holderOfSilver(cell.source).value
    runOf(dead).status shouldBe RunStatus.Running
    batchOf(cell.batch).status shouldBe BatchStatus.Planned
    runOut(cell.lease)
    dead
  }

  // At a point of its commit to its table of Silver: the next run takes its lease over, and
  // finishes its batch as the table says, once a reader has published what the LogStore has.
  for (kind <- Kind.All; point <- LogPoint.All) {
    val finish = finishAt(kind, recoveryInside(LogTable.Bronze, point))
    test(s"${kind.name}: a run that dies at $point of its commit to Silver ${finish.left}") {
      val cell = cellOf(kind)

      val dead = diesInside(cell, point)(inTheLogOf(silver(cell.source).uri))

      assertFinished(cell, finish, dead, cell.next(), wentOn = false)
    }
  }

  // At a point of its commit to its quarantine: the rows of the batch are not in Silver, whether
  // the quarantine has those that it set apart or not.
  for (point <- LogPoint.All) {
    val finish = finishAt(Kind.Range, recoveryInside(LogTable.Quarantine, point))
    test(
      s"${Kind.Range.name}: a run that dies at $point of its commit to its quarantine ${finish.left}"
    ) {
      val cell = cellOf(Kind.Range)

      val dead = diesInside(cell, point)(inTheLogOf(silverQuarantine(cell.source).uri))

      assertFinished(cell, finish, dead, cell.next(), wentOn = false)
    }
  }

  /**
   * A table of one source, made by a batch and then given another partitioning by the
   * configuration, with the state of the source in Silver reset: the next run makes the rows
   * again, in two commits, one that writes every row of the table again with the partitioning
   * of now, under no transaction, and then that of its rows (ADR-0028 §9).
   */
  private def repartitioning(): Cell = {
    val was = orders()
    toBronze(was, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(was))
    val of = orders(id = was.id.value, partitionBy = "[id]")
    actions.resetSilver(of, versionOf(of), asked) shouldBe a[OperatorActions.Outcome.Done]
    val had = Seq(("1", "10", false), ("2", "20", false))
    new Cell(
      of,
      seq = 2,
      toSilver(of, None, _),
      () => toSilver(of),
      () => (),
      (_, _) => had,
      () => toSilver(of),
      had,
      "amount",
      apart = 0
    )
  }

  private def partitioningOf(of: Source): Seq[String] =
    DeltaLog.forTable(spark, silver(of).uri).update().metadata.partitionColumns

  // The commit that gives the table its partitioning is none of the batch: a run that dies in
  // it leaves a batch that its table does not have, whether the commit is durable or not, and
  // the next run makes the batch again, on the table as that commit left it.
  for (point <- LogPoint.All) {
    test(
      s"a rebuild that gives its table another partitioning: a run that dies at $point of the " +
        s"commit that writes every row again ${Finish.Replayed.left}"
    ) {
      val cell = repartitioning()
      val first = versionAt(silver(cell.source))

      val dead = diesInside(cell, point)(theCommit(silver(cell.source).uri, first + 1))

      val next = cell.next()
      assertFinished(cell, Finish.Replayed, dead, next, wentOn = false)
      partitioningOf(cell.source) shouldBe Seq("id")
      // One commit that wrote every row again, by the run that died or by the one after it,
      // and that of the rows of the batch.
      versionAt(silver(cell.source)) shouldBe first + 2
      // The run that gave the table its partitioning says so: the one after it, where that
      // commit of the one that died was not durable.
      ingested(next).changed.repartitioned.isDefined shouldBe (point == LogPoint.BeforeInsert)
    }
  }

  // The commit of its rows comes after the table has its partitioning: it is as that of any
  // rebuild of the table of one source.
  for (point <- LogPoint.All) {
    val finish = finishAt(Kind.Whole, recoveryInside(LogTable.Bronze, point))
    test(
      s"a rebuild that gives its table another partitioning: a run that dies at $point of the " +
        s"commit of its rows ${finish.left}"
    ) {
      val cell = repartitioning()
      val first = versionAt(silver(cell.source))

      val dead = diesInside(cell, point)(theCommit(silver(cell.source).uri, first + 2))

      partitioningOf(cell.source) shouldBe Seq("id")
      assertFinished(cell, finish, dead, cell.next(), wentOn = false)
      versionAt(silver(cell.source)) shouldBe first + 2
    }
  }
}

object SilverFaultMatrixSpec {

  /** A row of Silver, for a cell: its key, a value of it, and whether it is marked deleted. */
  type Row = (String, String, Boolean)

  /** The kinds of batch of the matrix, each with the fault points that its run reaches. */
  sealed abstract class Kind(val name: String, val points: Seq[FaultPoint])

  object Kind {

    /** The rebuild of a table that one source writes: an overwrite of the whole table. */
    case object Whole extends Kind("a rebuild of the table of one source", FaultPoint.OfSilver)

    /** The rebuild of the rows of a source in a table that another source writes too. */
    case object Shared extends Kind("a rebuild in a table of two sources", FaultPoint.OfSilver)

    case object Range extends Kind("a range", FaultPoint.OfSilver)

    /** A reconciliation sets no row apart: a key that cannot be typed is left out, and counted. */
    private val OfAReconciliation =
      FaultPoint.OfSilver.filterNot(_ == FaultPoint.AfterQuarantineWrite)

    /** A reconciliation, with the next reconciliation as the run after it. */
    case object Reconciled extends Kind("a reconciliation", OfAReconciliation)

    /** A reconciliation, with a run into Silver as the run after it. */
    case object ReconciledBeforeARun
        extends Kind("a reconciliation before a run into Silver", OfAReconciliation)

    val All: Seq[Kind] = Seq(Whole, Shared, Range, Reconciled, ReconciledBeforeARun)
  }

  /** What the run after it does with the batch that a run left planned. */
  sealed abstract class Finish(val left: String, val taker: String)

  object Finish {

    case object Replayed extends Finish(Recovery.Replay.left, Recovery.Replay.taker)

    case object RolledForward extends Finish(Recovery.RollForward.left, Recovery.RollForward.taker)

    /** A reconciliation that is not written, by a run that reads no key of the source. */
    case object LeftToItsKind
        extends Finish(
          "leaves its batch to be given up by the run into Silver after it",
          "the run into Silver that took it gives the batch up"
        )
  }

  /**
   * What the oracle says of a batch, for a kind (`RecoveryOracle`; ADR-0028 §8): a run into
   * Silver gives up the reconciliation that it would have to run again, since it reads none of
   * the keys of the source.
   */
  def finishAt(kind: Kind, recovery: Recovery): Finish = (kind, recovery) match {
    case (Kind.ReconciledBeforeARun, Recovery.Replay) => Finish.LeftToItsKind
    case (_, Recovery.Replay) => Finish.Replayed
    case (_, Recovery.RollForward) => Finish.RolledForward
  }
}
