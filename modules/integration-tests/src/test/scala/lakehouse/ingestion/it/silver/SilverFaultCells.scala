package lakehouse.ingestion.it.silver

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{ConnectorKind, EngineColumns, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.SilverSequence
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.ingestion.JdbcIngestionSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.TimeLimitedCells
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore, SimulatedCrash}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.functions.col
import org.scalatest.TestSuite
import org.scalatest.matchers.should.Matchers

/**
 * The cells of the matrices of faults of a run into Silver, in one JVM: a source of each kind of
 * batch, made ready for the run that a cell is about, what a cell asks once its batch is
 * finished, and a run that dies inside a commit, at a point of the LogStore. The matrix of the
 * batches that keep their rows on the disks of their run (`SilverFaultMatrixSpec`) and that of
 * those that stage them (`SilverStagedFaultMatrixSpec`) are made of them, each with the batches
 * of its way, as a deployment decides it (`stagesFrom`).
 *
 * What a cell expects is said by the oracle that the matrix of Bronze has (`RecoveryOracle`):
 * the table of Silver says what the run that takes the lease of another does with the batch that
 * it left. Each cell ends with the ledger of its source, in Bronze and in Silver.
 */
trait SilverFaultCells extends JdbcIngestionSuite with SilverRunsSuite with TimeLimitedCells {
  this: TestSuite with Matchers =>

  import SilverFaultMatrixSpec._

  override protected def cellTimeLimit: FiniteDuration = 2.minutes

  // Each cell ends with the ledger of its source, in both layers.
  override protected def asksTheLedgerItself: Boolean = true

  // `PostgresLogStore`, behind hooks that stop a commit at a point of the LogStore: the cells of a
  // run that dies inside a commit arm them, and the others go through it untouched.
  override protected def sparkConf: Map[String, String] =
    super.sparkConf.updated("spark.delta.logStore.file.impl", classOf[HookedLogStore].getName)

  protected lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  protected val asked = OperatorRequest.of("ops.oncall", "the matrix of faults").value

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
   * @param notApplied how many of its changes its MERGE did not apply, and how many of those
   *   came late, where the batch is a range: what the run that finishes it records, whether it
   *   merged them or found them merged, by the commit of the run that died (P12.0)
   */
  final protected class Cell(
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
      val others: () => Unit = () => (),
      val notApplied: Option[(Long, Long)] = None
  ) {
    val batch: BatchId = BatchId(app(source), BatchSeq.of(seq).value)
    val lease: LeaseKey = LeaseKey.of(source.id, Layer.Silver)

    def run(hooks: FaultHooks): Outcome = attempt(hooks)
    def next(): Outcome = after()
  }

  /** A source of files whose `amount` is a number in Silver, and that lets half its rows be set apart. */
  protected def typed(silverTable: Option[String] = None): Source =
    orders(
      columns = "amount: { silver: { type: int } }",
      rejected = "0.5",
      silverTable = silverTable
    )

  protected val later = anHourAgo.plusSeconds(60)

  /** A batch of Bronze more, of one row that no batch of the cell has. */
  protected def oneMore(of: Source): Unit = toBronze(of, "z.csv", "id,amount\n9,90\n", later): Unit

  protected def cellOf(kind: Kind): Cell = kind match {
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
      // One change of its row, one that is its row already, one that is new, and one set apart.
      toBronze(of, "b.csv", "id,amount\n1,11\n2,20\n3,30\n4,many\n", later)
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
        apart = 1,
        notApplied = Some((1L, 0L))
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

  protected val tables = new java.util.concurrent.atomic.AtomicInteger(0)

  /** A source that loads a table of `sales` by its watermark, whose deletes are found by its keys. */
  protected def reconciledByItsKeys(table: String): Source = {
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

  /** A source that loads a table of `sales` whole, which widens what its types widen. */
  protected def wholeTable(table: String, silverTable: Option[String] = None): Source = {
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
           |load: { mode: full }
           |schema: { on_type_change: widen }
           |keys: [id]
           |targets:
           |  bronze: { table: bronze/$path }
           |  silver: { table: ${silverTable.getOrElse(
            s"silver/$path"
          )}, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
  }

  /**
   * A rebuild that widens a column of its table (ADR-0028 §12, ADR-0025 §4): a table of Silver of
   * two sources, each a table of a database loaded whole, whose amount the owner of one widens
   * after its first batch of Silver, with a value that only the wider type holds. Bronze takes
   * the wider type, and the next batch of Silver of the source cannot read its range, which a
   * widening cut: it is a rebuild of the rows of the source, which turns type widening on for the
   * table in a commit of its own, and then commits its rows, of the wider type. In a table of one
   * source a rebuild takes the place of the whole table, with its types, and turns nothing on.
   *
   * @return the cell, and the other source of the table, whose rows stay as they were
   */
  protected def widening(): Cell = {
    val n = tables.incrementAndGet()
    val (mine, theirs) = (s"widened_$n", s"widened_by_another_$n")
    asOwner { c =>
      Seq(mine, theirs).foreach { table =>
        execute(c, s"CREATE TABLE $table (id int PRIMARY KEY, amount numeric(8,2) NOT NULL)")
      }
      execute(c, s"INSERT INTO $theirs VALUES (7, 70.00)")
      execute(c, s"INSERT INTO $mine VALUES (1, 10.00), (2, 20.00)")
    }
    val them = wholeTable(theirs)
    val of = wholeTable(mine, Some(them.targets.silver.value.table.value))
    val together = Seq(them.id)
    ingested(launch(them, reading()))
    ingested(toSilver(them, others = Seq(of.id)))
    ingested(launch(of, reading()))
    ingested(toSilver(of, others = together))
    asOwner { c =>
      execute(c, s"ALTER TABLE $mine ALTER COLUMN amount TYPE numeric(12,2)")
      execute(c, s"UPDATE $mine SET amount = 1234567.89 WHERE id = 1")
    }
    ingested(launch(of, reading()))
    val had = Seq(("1", "1234567.89", false), ("2", "20.00", false))
    new Cell(
      of,
      seq = 2,
      toSilver(of, None, _, together),
      () => toSilver(of, others = together),
      // The source goes on: a row more, in the next snapshot.
      () => {
        asOwner(execute(_, s"INSERT INTO $mine VALUES (9, 90.00)"))
        ingested(launch(of, reading())): Unit
      },
      (_, _) => had,
      () => toSilver(of, others = together),
      had :+ (("9", "90.00", false)),
      "amount",
      apart = 0,
      // The rows of the other source are as they were, read with the wider type.
      others = () => (rowsOf(them, "amount") shouldBe Seq(("7", "70.00", false))): Unit
    )
  }

  /** The points that the batch of a rebuild that widens reaches: it sets nothing apart. */
  protected val OfAWidening: Seq[FaultPoint] =
    FaultPoint.OfSilver.filterNot(_ == FaultPoint.AfterQuarantineWrite)

  /** Whether the type widening of the table of Silver of a source is on. */
  protected def wideningOf(of: Source): Option[String] =
    DeltaLog
      .forTable(spark, silver(of).uri)
      .update()
      .metadata
      .configuration
      .get("delta.enableTypeWidening")

  /** One run of a reconciliation of the deletes of the source. */
  protected def reconcile(of: Source, hooks: FaultHooks = FaultHooks.Off): Outcome =
    reading(hooks).reconcile(
      SilverSequence
        .reconciling(of, Nil, None, spark, lakeRoot, database, stagesFrom, connectors.bind(of)),
      versionOf(of)
    )

  // ---------------------------------------------------------------------------------------------
  // What a cell asks
  // ---------------------------------------------------------------------------------------------

  /** The rows of Silver of a source: its key, a value of it, and whether the row is marked. */
  protected def rowsOf(of: Source, value: String): Seq[Row] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value)
      .select(col("id").cast("string"), col(value).cast("string"), col(EngineColumns.IsDeleted))
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getString(1), row.getBoolean(2)))
      .sorted

  protected def quarantined(of: Source): Long =
    if (!isThere(silverQuarantine(of))) 0L
    else spark.read.format("delta").load(silverQuarantine(of).uri).count()

  /**
   * The commit of a reconciliation says the clock of the source that its batch has in the
   * control plane (ADR-0028 §8), whichever run wrote it and whichever committed it: asked of the
   * last commit of the table, where the last batch committed is a reconciliation.
   */
  protected def saysItsClock(of: Source): Unit = {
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
  protected def runOut(lease: LeaseKey): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET expires_at = now() - interval '1 second' WHERE lease_key = ?",
      lease.value
    ) shouldBe 1: Unit
  }

  protected def rolledForward(outcome: Outcome): Outcome.RolledForward = outcome match {
    case done: Outcome.RolledForward => done
    case other => fail(s"no batch was rolled forward: $other")
  }

  protected def leftToItsKind(outcome: Outcome): Outcome.LeftToItsKind = outcome match {
    case left: Outcome.LeftToItsKind => left
    case other => fail(s"no batch was left to its kind: $other")
  }

  /**
   * The run ended as one that lost its lease: a failure that passes, which says so.
   *
   * @return what it said
   */
  protected def lostTheLease(outcome: Outcome, lease: LeaseKey): String = outcome match {
    case Outcome.Failed(_, failure, message) =>
      failure shouldBe FailureClass.Transient
      message should include(s"lost the lease of $lease")
      message
    case other => fail(s"the run did not lose its lease: $other")
  }

  protected def epochOf(run: RunId): Long = runOf(run).epoch.value.value

  /**
   * The batch that `left` planned was finished by `next` as the oracle says, under its number,
   * and `left` ends as `ABANDONED`: the run that took its lease over said so. Silver then has
   * the rows of the cell.
   */
  protected def assertFinished(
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
    cell.notApplied.foreach { case (all, late) =>
      val counts = runOf(next.run).counts
      (counts.rowsNotApplied, counts.rowsLate) shouldBe ((Some(all), Some(late)))
    }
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
  protected def assertSettled(cell: Cell): Unit = {
    val last = statuses(cell.source).last._1
    ingested(cell.settle()).batch.seq.value shouldBe last + 1
    rowsOf(cell.source, cell.value) shouldBe cell.settled
    quarantined(cell.source) shouldBe cell.apart
    saysItsClock(cell.source)
    cell.others()
    assertLedger(cell.source)
  }

  // ---------------------------------------------------------------------------------------------
  // A run that dies inside a commit, at a point of the LogStore
  // ---------------------------------------------------------------------------------------------

  /** Whether a file is of the log of the table at `uri`. */
  protected def inTheLogOf(uri: String)(file: Path): Boolean =
    file.toUri.getPath.startsWith(new Path(uri).toUri.getPath + "/_delta_log/")

  /** Whether a file is the commit of a version of the table at `uri`. */
  protected def theCommit(uri: String, version: Long)(file: Path): Boolean =
    inTheLogOf(uri)(file) && file.getName == f"$version%020d.json"

  /** The run of a cell, which dies at `point` of the first commit that `of` says. */
  protected def diesInside(cell: Cell, point: LogPoint)(of: Path => Boolean): RunId = {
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

}
