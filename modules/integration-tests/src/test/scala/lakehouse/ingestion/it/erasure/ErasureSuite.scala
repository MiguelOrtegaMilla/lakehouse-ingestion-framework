package lakehouse.ingestion.it.erasure

import java.nio.file.Files
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import lakehouse.ingestion.core.config.{Profile, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{ErasurePoint, FaultHooks, FaultPoint}
import lakehouse.ingestion.engine.control.{ControlDatabase, Deletions, Leases}
import lakehouse.ingestion.engine.delta.{
  CommitMetadata,
  DeltaTableTransactions,
  KernelSequenceStates,
  SequenceStates
}
import lakehouse.ingestion.engine.erasure.Erasures
import lakehouse.ingestion.engine.silver.MaskKey
import lakehouse.ingestion.it.vacuum.VacuumSuite
import org.apache.spark.sql.SparkSession
import org.scalatest.TestSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the suites of the erasure of a person share (ADR-0035; discovery §17, P12.4): an engine
 * of erasures over the lake of the suite, with hooks at its points; the keys, which are texts
 * that nothing else writes, so that a test can look for one wherever it should not be; and a
 * source with rows of three people in Bronze, in Silver and in what Silver set apart.
 */
trait ErasureSuite extends VacuumSuite { this: TestSuite with Matchers =>

  // An erasure takes away rows that a batch counted: each test asks the ledger of its sources
  // before it erases, and not after.
  override protected def asksTheLedgerItself: Boolean = true

  protected val Week = 7.days.toMillis
  protected val Month = 30.days.toMillis

  protected val Anna = "anna-7f3a9c"
  protected val Bob = "bob-51e0d2"
  protected val Carl = "carl-c94b7e"

  protected val request = OperatorRequest.of("dpo", "the request 2026-118 of a customer").value

  /** For how long an erasure of these tests waits for the leases of the other sequences. */
  protected val Waits = 3.seconds

  /**
   * The erasures of a process: those of the suite, unless a session of another is given.
   *
   * @param control how the process reaches the control plane: as the suite does, unless the
   *   test gives it another way, one that it breaks
   */
  protected def erasuresOn(
      session: SparkSession = spark,
      hooks: FaultHooks = FaultHooks.Off,
      waits: FiniteDuration = Waits,
      control: ControlDatabase = database,
      leases: LeaseTiming = timing,
      tries: Profile.Retries = retries,
      statesOf: (SparkSession, DeltaTableTransactions) => SequenceStates =
        new KernelSequenceStates(_, _)
  ): Erasures = new Erasures(control, session, lakeRoot, leases, tries, waits, hooks, statesOf)

  /** Hooks that do `action` when an erasure reaches `where`, and nothing anywhere else. */
  protected def erasingAt(where: ErasurePoint)(action: RunStart => Unit): FaultHooks =
    new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def erasing(point: ErasurePoint, run: RunStart): Unit =
        if (point == where) action(run)
    }

  protected def erase(
      of: Source,
      keys: Seq[String],
      hooks: FaultHooks = FaultHooks.Off,
      sharing: Seq[Source] = Nil,
      maskKey: Option[MaskKey] = None,
      control: ControlDatabase = database,
      leases: LeaseTiming = timing
  ): Erasures.Outcome =
    erasuresOn(hooks = hooks, control = control, leases = leases).erase(
      of,
      versionOf(of),
      request,
      Erasures.Keys.of(of, keys.map(Seq(_))).value,
      sharing,
      maskKey
    )

  protected def erased(outcome: Erasures.Outcome): Erasures.Outcome.Done = outcome match {
    case done: Erasures.Outcome.Done => done
    case other => fail(s"nothing was erased: $other")
  }

  protected def notErased(outcome: Erasures.Outcome): Erasures.Outcome.Failed = outcome match {
    case failed: Erasures.Outcome.Failed => failed
    case other => fail(s"the erasure did not fail: $other")
  }

  protected def deletionsOf(run: RunId): Seq[Deletions.Record] = database.run(Deletions.of(_, run))

  /** What the commits of an erasure of a source say of themselves. */
  protected def saidOfItsCommits(run: RunId, of: Source): Option[String] =
    Some(CommitMetadata.deletion(run, of.id, TxnAppId.of(of.id, Layer.Bronze), RunKind.Erase))

  /** The rows of a table of a source, each by its key and one value, in their order. */
  protected def rowsIn(table: TableLocation, value: String = "amount"): Seq[(String, String)] =
    spark.read
      .format("delta")
      .load(table.uri)
      .select("id", value)
      .collect()
      .toSeq
      .map(row => String.valueOf(row.get(0)) -> String.valueOf(row.get(1)))
      .sorted

  /** What Silver set apart of the rows of a source: the rows of Bronze, as text. */
  protected def setApartOf(of: Source): Seq[String] =
    spark.read
      .format("delta")
      .load(silverQuarantine(of).uri)
      .select(Quarantine.RawRecord)
      .collect()
      .toSeq
      .map(_.getString(0))
      .sorted

  /** Every line of the log of a table that a commit after `version` wrote, and its checkpoints. */
  protected def writtenAfter(table: TableLocation, version: Long): Seq[String] = {
    val log = directoryOf(table).resolve("_delta_log")
    val files = Files.list(log).iterator().asScala.toVector
    def versionOf(name: String): Option[Long] = name.takeWhile(_.isDigit).toLongOption
    val commits = files.filter { file =>
      val name = file.getFileName.toString
      name.endsWith(".json") && versionOf(name).exists(_ > version)
    }
    val checkpoints = files.filter { file =>
      val name = file.getFileName.toString
      name.contains(".checkpoint") && name.endsWith(".parquet") && versionOf(name).exists(
        _ > version
      )
    }
    commits.flatMap(Files.readAllLines(_).asScala) ++
      checkpoints.flatMap(file => spark.read.parquet(file.toUri.toString).toJSON.collect().toSeq)
  }

  /** Lands the rows as one file of Parquet of a source, with the types that they have. */
  protected def dropParquet(
      of: Source,
      name: String,
      rows: org.apache.spark.sql.DataFrame
  ): Unit = {
    val written = Files.createTempDirectory("parquet-")
    rows.coalesce(1).write.mode("overwrite").parquet(written.toString)
    val part = Files.list(written).filter(_.toString.endsWith(".parquet")).findFirst().get
    val target = landingDirectory.resolve(of.id.value.replace('.', '_')).resolve(name)
    Files.copy(part, target)
    Files.setLastModifiedTime(target, java.nio.file.attribute.FileTime.from(anHourAgo)): Unit
  }

  protected def hasACheckpointAt(table: TableLocation, version: Long): Boolean =
    Files
      .list(directoryOf(table).resolve("_delta_log"))
      .iterator()
      .asScala
      .map(_.getFileName.toString)
      .exists(name => name.startsWith(f"$version%020d.checkpoint"))

  protected def epochOf(key: LeaseKey): Long = database.run(Leases.find(_, key)).fold(0L)(_.epoch)

  /**
   * A source with a table of Silver whose amounts are whole numbers, with two batches in
   * Bronze and in Silver: three people, one of them in both batches, and two rows that Silver
   * set apart, for an amount that is no number, one of them of that person.
   *
   * @param saved whether its tables have the state of its sequences saved already (ADR-0037
   *   §2), so that an erasure commits to each what it deletes and nothing else: as they are
   *   for every test that is not of what an erasure saves
   */
  protected def threePeople(
      silverTable: Option[String] = None,
      id: Option[String] = None,
      saved: Boolean = true
  ): Source = {
    val ours = id.fold(
      orders(
        columns = "amount: { silver: { type: int } }",
        rejected = "0.9",
        silverTable = silverTable
      )
    )(
      orders(
        _,
        columns = "amount: { silver: { type: int } }",
        rejected = "0.9",
        silverTable = silverTable
      )
    )
    withThreePeople(ours, saved)
  }

  /** The two batches of `threePeople`, in Bronze and in Silver, of a source that has none. */
  protected def withThreePeople(ours: Source, saved: Boolean = true): Source = {
    toBronze(ours, "a1.csv", s"id,amount\n$Anna,10\n$Bob,20\n$Anna,no number\n")
    ingested(toSilver(ours))
    toBronze(ours, "a2.csv", s"id,amount\n$Anna,11\n$Carl,30\n$Carl,none\n", later)
    ingested(toSilver(ours))
    rowsIn(silver(ours)) shouldBe Seq(Anna -> "11", Bob -> "20", Carl -> "30")
    setApartOf(ours) should have size 2
    assertSilverLedger(ours)
    assertLedger(ours)
    if (saved) Layer.All.foreach(stateSaved(ours, _))
    ours
  }

  /** The tables that an erasure of a source with a table of Silver deletes from, in its order. */
  protected def tablesOf(of: Source): Seq[TableLocation] =
    Seq(silver(of), bronze(of), silverQuarantine(of))

  /** The leases that an erasure of such a source holds, where no other source shares a table. */
  protected def leasesOf(of: Source): Seq[LeaseKey] =
    tablesOf(of).map(leaseOf) ++ Seq(LeaseKey.of(of.id, Layer.Bronze), silverKey(of))

  /**
   * The run of an erasure of a source that died, as a process that died leaves it: its run
   * running, and its leases held, which are made to run out here.
   */
  protected def deadErasureOf(of: Source): RunId = {
    val dead = holderOf(of).value
    val record = runOf(dead)
    (record.start.kind, record.status) shouldBe ((RunKind.Erase, RunStatus.Running))
    // Those that it holds: before it deletes, the leases of the other sequences are not its.
    leasesOf(of)
      .filter(key => database.run(Leases.find(_, key)).flatMap(_.holder).exists(_.run == dead))
      .foreach(runsOut)
    dead
  }

  /**
   * What is said of what a run did in each table of a source that it looked at, in the order
   * in which an erasure deletes from them.
   */
  protected def saidIn(of: Source, run: RunId): Seq[Option[Deletions.Said]] = {
    val records = deletionsOf(run)
    val inOrder =
      tablesOf(of).map(leaseOf).flatMap(lease => records.find(_.deletion.lease == lease))
    inOrder should have size records.size.toLong
    inOrder.map(_.result)
  }

  import ErasureSuite._

  protected val Dan = "dan-0be61f"

  /** The source takes a batch more, into Bronze and into Silver: the row of another person. */
  protected def goesOn(ours: Source): Unit = {
    toBronze(ours, "a3.csv", s"id,amount\n$Dan,40\n", laterStill)
    ingested(toSilver(ours)): Unit
  }

  /** The people whose rows each table of the source has, each as many times as it has one. */
  protected def peopleIn(ours: Source): Seq[Seq[String]] = Seq(
    rowsIn(silver(ours)).map(_._1),
    rowsIn(bronze(ours)).map(_._1),
    setApartOf(ours).map(record => Seq(Anna, Bob, Carl, Dan).filter(record.contains).mkString)
  )

  /** An erasure of Anna by this JVM, which ends well: its run, and the rows that it deleted. */
  protected def erasedHere(ours: Source): (RunId, Seq[Long]) = {
    val done = erased(erase(ours, Seq(Anna)))
    done.run -> done.erased.map(_.rows)
  }

  /**
   * What comes after an erasure of a source that ended halfway, with its leases run out.
   *
   * @param sourceFirst whether the source goes on before the erasure is asked for again
   * @param again an erasure of the same key, which ends well: its run, and how many rows it
   *   deleted from each table, in its order; by this JVM, unless a test has a process do it
   */
  protected def recovers(
      ours: Source,
      dead: RunId,
      left: Left,
      sourceFirst: Boolean,
      again: Source => (RunId, Seq[Long]) = erasedHere
  ): Unit = {
    // What the one that died left: the rows of the key gone from the tables that it committed
    // in, and there in the rest; and it says nothing of what it did.
    peopleIn(ours).map(_.count(_ == Anna)) shouldBe
      Rows.zipWithIndex.map { case (rows, table) => if (table < left.deleted) 0 else rows.toInt }
    saidIn(ours, dead) shouldBe Seq.fill(left.looked)(None)

    if (sourceFirst) goesOn(ours)
    val (next, deletedByNext) = again(ours)
    // Each table has a checkpoint of the version that the next left it at, whether it
    // committed there or found the commit of the one that died: the commits before it go from
    // its log together.
    tablesOf(ours).map(table => hasACheckpointAt(table, versionAt(table))) shouldBe
      Seq(true, true, true)
    if (!sourceFirst) goesOn(ours)

    // The run that died is ended as abandoned, and what it did in each table that it had
    // looked at is said by the next erasure: what its commit there says, or that it made none.
    runOf(dead).status shouldBe RunStatus.Abandoned
    saidIn(ours, dead)
      .map(_.value)
      .map(said => said.foundBy -> said.deleted.delete.map(_.rows)) shouldBe
      Rows.take(left.looked).zipWithIndex.map { case (rows, table) =>
        Some(next) -> Option.when(table < left.deleted)(rows)
      }
    // The next deletes from the tables that the one that died left, and says it itself.
    deletedByNext shouldBe
      Rows.zipWithIndex.map { case (rows, table) => if (table < left.deleted) 0L else rows }
    deletionsOf(next).map(_.result.value.foundBy) shouldBe Seq.fill(3)(None)

    // No table has a row of the key, each has every other row once, and nothing is held.
    peopleIn(ours) shouldBe Seq(Seq(Bob, Carl, Dan), Seq(Bob, Carl, Carl, Dan), Seq(Carl))
    (leasesOf(ours).map(key => database.run(Leases.find(_, key)).flatMap(_.holder))) shouldBe
      Seq.fill(5)(None)

    // Once: the erasure after it looks for nothing, and has nothing to delete.
    val (after, deletedAfter) = again(ours)
    deletedAfter shouldBe Seq(0L, 0L, 0L)
    deletionsOf(dead).map(_.result.value.foundBy) shouldBe Seq.fill(left.looked)(Some(next))
    (deletionsOf(next) ++ deletionsOf(after)).map(_.result.value.foundBy).distinct shouldBe
      Seq(None)
    peopleIn(ours) shouldBe Seq(Seq(Bob, Carl, Dan), Seq(Bob, Carl, Carl, Dan), Seq(Carl)): Unit
  }
}

object ErasureSuite {

  /** The tables that an erasure deletes from, in its order, as a test names them. */
  val Tables: Seq[String] = Seq("Silver", "Bronze", "what Silver set apart")

  /** The rows of the key that each has, in the source of the matrix. */
  val Rows: Seq[Long] = Seq(1L, 3L, 1L)

  /**
   * What an erasure that ended halfway left, for the next erasure to find.
   *
   * @param looked how many of its tables it had looked at, the first first: those that the
   *   next erasure says something of
   * @param deleted how many of them it had committed its delete in
   */
  final case class Left(looked: Int, deleted: Int) {

    def said: String =
      if (looked == 0) "is not looked for, having looked at no table, and the next deletes all"
      else {
        val did =
          if (deleted == 0) "nothing"
          else s"what it deleted from ${Tables.take(deleted).mkString(" and ")}"
        val nothing =
          if (deleted == looked) "" else s", and no commit in ${Tables(looked - 1)}"
        val rest = if (deleted == Tables.size) "nothing left" else "the rest"
        s"is said by the next with $did$nothing, which deletes $rest"
      }
  }
}
