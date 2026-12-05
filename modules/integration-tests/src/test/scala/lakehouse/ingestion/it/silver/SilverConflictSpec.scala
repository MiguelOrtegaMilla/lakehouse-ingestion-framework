package lakehouse.ingestion.it.silver

import java.time.{Clock, Instant, ZoneOffset}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._
import scala.concurrent.{Await, Promise}
import scala.util.Try

import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.SilverSequence
import lakehouse.ingestion.it.ingestion.JdbcIngestionSuite
import lakehouse.ingestion.it.support.TimeLimitedCells
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A write of a run into Silver that meets another writer at its commit, for real (discovery
 * §17, P10.11; ADR-0028 §7, §9; ADR-0022): the run of another source commits to the table at
 * the moment the commit of the write is about to take its version, at a hook of the LogStore,
 * so that Delta finds the commit of the other between what the write read and the version that
 * it takes. What Delta then says is Delta's own, with nothing of it thrown by a test.
 *
 * '''The other writer is a run of the engine''', of another source of the table: the writers
 * that a table of Silver has. A table that several sources write and that is partitioned by a
 * key alone is the one whose `MERGE`s meet (ADR-0028 §7): none names its partition as a
 * literal, and Delta cannot tell that the rows of one are none of those that the other read. In
 * one partitioned by the source, the same two runs at the same moment do not meet, which is the
 * control. And the rebuild of the table that the configuration gives to one source meets the
 * first rows of a source that the configuration does not name, which it would take away
 * (ADR-0028 §9).
 *
 * The other writer runs in this JVM as another process would: in a session of its own and on a
 * thread of its own, with a service of its own. Delta holds a lock of its JVM on the log of a
 * table while it commits to it, which two processes do not share: it is set off for the suite
 * (`spark.databricks.delta.commitLock.enabled`), so that the commit of the other is not made to
 * wait for the one that it is to come before. What keeps two commits from one version is then
 * what keeps those of two processes from it, the LogStore.
 */
final class SilverConflictSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with JdbcIngestionSuite
    with SilverRunsSuite
    with TimeLimitedCells {

  override protected def cellTimeLimit: FiniteDuration = 3.minutes

  override protected def sparkConf: Map[String, String] =
    super.sparkConf
      .updated("spark.delta.logStore.file.impl", classOf[HookedLogStore].getName)
      .updated("spark.databricks.delta.commitLock.enabled", "false")

  // A run tries again for a minute: far longer than a conflict that is met once takes.
  override protected def retries: Profile.Retries =
    Profile.Retries(budget = 1.minute, firstBackoff = 200.millis, maxBackoff = 1.second)

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "a rebuild of the table").value

  private val later = anHourAgo.plusSeconds(60)

  // ---------------------------------------------------------------------------------------------
  // Another writer, at the commit of a write
  // ---------------------------------------------------------------------------------------------

  /** What another process does: in a session of its own, on a thread of its own. */
  private def elsewhere[T](body: SparkSession => T): T = {
    val done = Promise[T]()
    val thread = new Thread(() => done.complete(Try(body(spark.newSession()))): Unit)
    thread.setName("another writer")
    thread.setDaemon(true)
    thread.start()
    Await.result(done.future, 2.minutes)
  }

  private def serviceOn(session: SparkSession, at: Instant = Now): IngestionService =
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
  private def silverElsewhere(of: Source, others: Seq[SourceId]): Outcome = elsewhere { session =>
    serviceOn(session).run(
      SilverSequence.of(of, others, None, session, lakeRoot, database, stagesFrom),
      versionOf(of),
      None
    )
  }

  /** A batch of Bronze of one file of a source, by another writer. */
  private def bronzeElsewhere(of: Source, file: String, text: String, at: Instant): Outcome = {
    drop(of, file, text, at)
    elsewhere(session => serviceOn(session, at.plusSeconds(3600)).run(of, versionOf(of)))
  }

  /** Whether a file is of the log of the table at `uri`. */
  private def inTheLogOf(uri: String)(file: Path): Boolean =
    file.toUri.getPath.startsWith(new Path(uri).toUri.getPath + "/_delta_log/")

  /**
   * Runs `run` with another writer at its commits: at the moment each of the next `times`
   * commits to `table` is about to take its version, `another` is done, and the commit goes on
   * once it has ended. What it throws is kept, and not thrown into the commit that it is done
   * under.
   *
   * @return what `run` gave, and what each of the others did
   */
  private def underItsCommits[T, A](table: TableLocation, times: Int = 1)(another: Int => A)(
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
  // Sources, and what Silver has of them
  // ---------------------------------------------------------------------------------------------

  /**
   * Two sources of files that write one table of Silver, each with its first batch there: ours,
   * with the rows 1 and 2, and theirs, with the rows 1 and 7. Then a batch of Bronze more of
   * each, which no run into Silver has read: ours changes the row 1 and adds the row 3, and
   * theirs changes its row 1 and adds the row 8.
   */
  private def sharing(partitionBy: String): (Source, Source) = {
    val theirs = orders(partitionBy = partitionBy)
    val ours =
      orders(partitionBy = partitionBy, silverTable = Some(theirs.targets.silver.value.table.value))
    toBronze(theirs, "t.csv", "id,amount\n1,70\n7,77\n")
    ingested(toSilver(theirs, others = Seq(ours.id)))
    toBronze(ours, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(ours, others = Seq(theirs.id)))
    toBronze(theirs, "u.csv", "id,amount\n1,71\n8,80\n", later)
    toBronze(ours, "b.csv", "id,amount\n1,11\n3,30\n", later)
    (ours, theirs)
  }

  private val OursBefore = Seq(("1", "10", false), ("2", "20", false))
  private val OursAfter = Seq(("1", "11", false), ("2", "20", false), ("3", "30", false))
  private val TheirsAfter = Seq(("1", "71", false), ("7", "77", false), ("8", "80", false))

  /** The rows of Silver of a source: its key, a value of it, and whether the row is marked. */
  private def rowsOf(of: Source, value: String): Seq[(String, String, Boolean)] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value)
      .select(col("id").cast("string"), col(value).cast("string"), col(EngineColumns.IsDeleted))
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getString(1), row.getBoolean(2)))
      .sorted

  private def amountsOf(of: Source): Seq[(String, String, Boolean)] = rowsOf(of, "amount")

  /** The version of the table of Silver that a run committed its batch at. */
  private def versionOfSilver(of: Source, done: Outcome.Ingested): Long =
    done.outputs.find(_.table == of.targets.silver.value.table).value.version.value

  // ---------------------------------------------------------------------------------------------
  // A MERGE that another MERGE commits under
  // ---------------------------------------------------------------------------------------------

  test(
    "in a table partitioned by a key alone, a merge that the run of another source commits " +
      "under is tried again by its run, and committed once"
  ) {
    val (ours, theirs) = sharing(partitionBy = "[id]")

    val (outcome, others) = underItsCommits(silver(ours)) { _ =>
      silverElsewhere(theirs, Seq(ours.id))
    }(toSilver(ours, others = Seq(theirs.id)))

    // The other merged its range under the first attempt of the merge, from start to end.
    val theirDone = ingested(others.loneElement.get)
    theirDone.batch shouldBe BatchId(app(theirs), BatchSeq.of(2).value)
    // The run met the conflict of Delta, tried again, and committed its batch: after the other.
    val done = ingested(outcome)
    done.batch shouldBe BatchId(app(ours), BatchSeq.of(2).value)
    val counts = runOf(done.run).counts
    counts.writeConflicts shouldBe Some(1)
    counts.retries shouldBe None
    versionOfSilver(ours, done) shouldBe versionOfSilver(theirs, theirDone) + 1
    statuses(ours) shouldBe Seq((1L, "COMMITTED"), (2L, "COMMITTED"))
    amountsOf(ours) shouldBe OursAfter
    amountsOf(theirs) shouldBe TheirsAfter
    assertLedger(ours)
    assertLedger(theirs)
  }

  test(
    "in a table partitioned by the source, the same merge does not meet the other: Delta " +
      "commits it at the next version, with nothing tried again"
  ) {
    val (ours, theirs) = sharing(partitionBy = "[_source_id]")

    val (outcome, others) = underItsCommits(silver(ours)) { _ =>
      silverElsewhere(theirs, Seq(ours.id))
    }(toSilver(ours, others = Seq(theirs.id)))

    val theirDone = ingested(others.loneElement.get)
    val done = ingested(outcome)
    done.batch shouldBe BatchId(app(ours), BatchSeq.of(2).value)
    // The version that the merge was to take was taken, and Delta took the next for it, within
    // the one attempt of the write: the batch records the version that the log has it at.
    val counts = runOf(done.run).counts
    counts.writeConflicts shouldBe Some(0)
    counts.retries shouldBe None
    versionOfSilver(ours, done) shouldBe versionOfSilver(theirs, theirDone) + 1
    amountsOf(ours) shouldBe OursAfter
    amountsOf(theirs) shouldBe TheirsAfter
    assertLedger(ours)
    assertLedger(theirs)
  }

  test(
    "a merge that meets another at every attempt ends its run as a conflict once its budget " +
      "is spent, with its batch planned, which the next run commits"
  ) {
    val (ours, theirs) = sharing(partitionBy = "[id]")
    val short =
      Profile.Retries(budget = 3.seconds, firstBackoff = 200.millis, maxBackoff = 500.millis)

    // Under each attempt, the other source merges a range: the one that it had, and then one of
    // a batch of Bronze more each time.
    val (outcome, others) = underItsCommits(silver(ours), times = 20) { n =>
      if (n > 1)
        ingested(
          bronzeElsewhere(
            theirs,
            s"u$n.csv",
            s"id,amount\n8,${80 + n}\n",
            later.plusSeconds(60L * n)
          )
        )
      ingested(silverElsewhere(theirs, Seq(ours.id)))
    }(toSilver(ours, others = Seq(theirs.id), tries = short))

    withClue(others.filter(_.isFailure))(others.forall(_.isSuccess) shouldBe true)
    val said = outcome match {
      case Outcome.Failed(_, FailureClass.Conflict, message) => message
      case other => fail(s"the run did not end as a conflict: $other")
    }
    said should include("another writer changed what a write of the run read")
    said should include("The run tried again")
    said should include("and its budget of retries (retries.budget, 3s) is spent")
    // Each attempt met one, and each but the first was a retry after a conflict.
    others.size should be >= 2
    runOf(outcome.run).counts.writeConflicts shouldBe Some(others.size - 1)
    statuses(ours) shouldBe Seq((1L, "COMMITTED"), (2L, "PLANNED"))
    holderOfSilver(ours) shouldBe None
    amountsOf(ours) shouldBe OursBefore

    // Left alone, the next run commits the batch that was left, as it was planned.
    val done = ingested(toSilver(ours, others = Seq(theirs.id)))
    done.batch shouldBe BatchId(app(ours), BatchSeq.of(2).value)
    runOf(done.run).counts.writeConflicts shouldBe Some(0)
    amountsOf(ours) shouldBe OursAfter
    assertLedger(ours)
    assertLedger(theirs)
  }

  // ---------------------------------------------------------------------------------------------
  // Rebuilds
  // ---------------------------------------------------------------------------------------------

  test(
    "the rebuild of the table of one source under which a source that the configuration does " +
      "not name commits its first rows meets a conflict, and is refused when it is tried again"
  ) {
    val own = orders()
    toBronze(own, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(own))
    actions.resetSilver(own, versionOf(own), asked) shouldBe a[OperatorActions.Outcome.Done]
    // Another source that writes the table, which the configuration of the run does not have.
    val gone = orders(silverTable = Some(own.targets.silver.value.table.value))
    toBronze(gone, "g.csv", "id,amount\n7,70\n")

    val (outcome, others) = underItsCommits(silver(own)) { _ =>
      silverElsewhere(gone, Seq(own.id))
    }(toSilver(own))

    ingested(others.loneElement.get).batch shouldBe BatchId(app(gone), BatchSeq.of(1).value)
    // The overwrite of the whole table read the table by its transaction, and the rows of the
    // other were committed under it: a conflict, and the attempt after it sees them, and
    // refuses to take them away (ADR-0028 §9).
    val refused = failed(outcome)
    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(s"has a row of another source than ${own.id.value}")
    runOf(refused.run).counts.writeConflicts shouldBe Some(1)
    statuses(own) shouldBe Seq((1L, "COMMITTED"), (2L, "PLANNED"))
    amountsOf(gone) shouldBe Seq(("7", "70", false))
    amountsOf(own) shouldBe OursBefore

    // Named again by the configuration, the table is shared, and the rebuild is of its rows.
    ingested(toSilver(own, others = Seq(gone.id))).batch shouldBe
      BatchId(app(own), BatchSeq.of(2).value)
    amountsOf(gone) shouldBe Seq(("7", "70", false))
    amountsOf(own) shouldBe OursBefore
    assertLedger(own)
    assertLedger(gone)
  }

  test("two sources whose first batches make one table of Silver at once both have their rows") {
    val theirs = orders()
    val ours = orders(silverTable = Some(theirs.targets.silver.value.table.value))
    toBronze(theirs, "t.csv", "id,amount\n1,70\n7,77\n")
    toBronze(ours, "a.csv", "id,amount\n1,10\n2,20\n")
    isThere(silver(ours)) shouldBe false

    // The commit that makes the table, of ours, finds it made: by the first batch of theirs.
    val (outcome, others) = underItsCommits(silver(ours)) { _ =>
      silverElsewhere(theirs, Seq(ours.id))
    }(toSilver(ours, others = Seq(theirs.id)))

    val theirDone = ingested(others.loneElement.get)
    versionOfSilver(theirs, theirDone) shouldBe 0L
    // The write looked at the table again, which it had taken for one that was not there, and
    // wrote its rows to it: the conflict is of the write, and the run tried nothing again.
    val done = ingested(outcome)
    versionOfSilver(ours, done) shouldBe 1L
    val counts = runOf(done.run).counts
    counts.writeConflicts shouldBe Some(1)
    counts.retries shouldBe None
    amountsOf(ours) shouldBe OursBefore
    amountsOf(theirs) shouldBe Seq(("1", "70", false), ("7", "77", false))
    assertLedger(ours)
    assertLedger(theirs)
  }

  // ---------------------------------------------------------------------------------------------
  // A reconciliation
  // ---------------------------------------------------------------------------------------------

  /** A table of `sales` with these rows, each changed an hour ago by the clock of the source. */
  private def table(name: String, rows: (Int, String)*): Unit = asOwner { c =>
    execute(
      c,
      s"CREATE TABLE $name (id int PRIMARY KEY, name text, updated_at timestamptz NOT NULL)"
    )
    rows.foreach { case (id, value) =>
      execute(c, s"INSERT INTO $name VALUES ($id, '$value', now() - interval '1 hour')")
    }
  }

  /**
   * A source that loads a table of `sales` by its watermark, whose deletes are found by its
   * keys, with a table of Silver that is partitioned by its key.
   */
  private def reconciledByItsKeys(table: String, silverTable: Option[String] = None): Source = {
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
           |  silver: { table: ${silverTable.getOrElse(s"silver/$path")}, partition_by: [id] }
           |""".stripMargin
      )
      .value
      .value
  }

  test(
    "a reconciliation that the run of another source commits under is tried again, reads the " +
      "keys of its source again, and marks its rows once"
  ) {
    table("conflict_ours", 1 -> "a", 2 -> "b", 3 -> "c")
    table("conflict_theirs", 1 -> "x", 7 -> "y")
    val ours = reconciledByItsKeys("conflict_ours")
    val theirs =
      reconciledByItsKeys("conflict_theirs", Some(ours.targets.silver.value.table.value))
    ingested(launch(ours, reading()))
    ingested(toSilver(ours, others = Seq(theirs.id)))
    // The first batch of theirs is in Bronze, and no run has taken it into Silver.
    ingested(launch(theirs, reading()))
    asOwner(execute(_, "DELETE FROM conflict_ours WHERE id = 2"))

    val (outcome, others) = underItsCommits(silver(ours)) { _ =>
      silverElsewhere(theirs, Seq(ours.id))
    } {
      reading().reconcile(
        SilverSequence
          .reconciling(
            ours,
            Seq(theirs.id),
            None,
            spark,
            lakeRoot,
            database,
            stagesFrom,
            connectors.bind(ours)
          ),
        versionOf(ours)
      )
    }

    ingested(others.loneElement.get).batch shouldBe BatchId(app(theirs), BatchSeq.of(1).value)
    val done = ingested(outcome)
    done.batch shouldBe BatchId(app(ours), BatchSeq.of(2).value)
    val counts = runOf(done.run).counts
    counts.writeConflicts shouldBe Some(1)
    counts.retries shouldBe None
    statuses(ours) shouldBe Seq((1L, "COMMITTED"), (2L, "COMMITTED"))
    rowsOf(ours, "name") shouldBe Seq(("1", "a", false), ("2", "b", true), ("3", "c", false))
    rowsOf(theirs, "name") shouldBe Seq(("1", "x", false), ("7", "y", false))
    assertLedger(ours)
    assertLedger(theirs)
  }
}
