package lakehouse.ingestion.it.cli

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.sql.Connection
import java.time.{Instant, OffsetDateTime}

import scala.concurrent.duration._
import scala.util.Using

import lakehouse.ingestion.cli.{Main, RunSession}
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{
  CommandProcess,
  CoordinationSchema,
  CoordinationStores,
  DeploymentFiles,
  HeldMain,
  LocalSparkSuite,
  ProxiedPostgres
}
import org.apache.spark.sql.SparkSession
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `reconcile-deletes` from end to end (ADR-0028 §8, discovery §14.1), as whoever
 * schedules a source starts it: on a profile and the sources of a deployment in files, a control
 * plane that `migrate` made, a lake on disk and a table of a real PostgreSQL, with the exit code
 * as all that it says to whoever started it.
 *
 * What a reconciliation marks and brings back is tested by the engine's own suite
 * (`ReconcileDeletesSpec`); here, that the command puts it together, chains its runs as it is to,
 * and ends in the code of what happened: 0 for a reconciliation and for nothing to reconcile; 2
 * beside a run into Silver of the same source, either way; 3 for a source that is cut, by a
 * proxy, while its keys are read, after which a run into Silver gives the reconciliation up and
 * goes on; 4 for a source whose deletes are not found by its keys; and 5 for a batch of the source
 * that a run left planned, which the command finishes first, while it sets more rows apart than
 * the source allows.
 */
final class ReconcileDeletesCommandSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with ControlPlaneSuite {

  private lazy val files =
    new DeploymentFiles(pg, Files.createTempDirectory("reconcile-command-"))
  import files.{arguments, connection, validProfile}

  private var behindAProxy: Option[ProxiedPostgres] = None

  /** A source of its own behind a proxy, started for the test that cuts its connection. */
  private def proxied: ProxiedPostgres = behindAProxy.getOrElse {
    val started = ProxiedPostgres.start()
    behindAProxy = Some(started)
    started
  }

  override def afterAll(): Unit =
    try behindAProxy.foreach(_.stop())
    finally
      try files.close()
      finally super.afterAll()

  /** The safety margin of the load of every source here, in seconds: short, for the tests. */
  private val Margin = 2

  private val ByKeys = "deletes: { strategy: key_reconciliation }"

  /**
   * A profile whose steps that fail with an error that passes are tried for four seconds: no
   * shorter than the LogStore waits for its database, three times the timeout of a connection.
   */
  private lazy val hurried: Path = files.profileFile(
    coordination =
      connection("ingest_coordination", pg.password("ingest_coordination"), connect = "1s"),
    retries = Some("4s")
  )

  // ---------------------------------------------------------------------------------------------
  // A table of the source, and a source that loads it by its watermark
  // ---------------------------------------------------------------------------------------------

  private def ownerOfSales(): Connection = pg.connect("sales_owner", "sales")

  private def sql(connect: () => Connection)(statements: String*): Unit =
    Using.resource(connect())(c =>
      Using.resource(c.createStatement())(s => statements.foreach(s.execute(_): Unit))
    )

  /** A table of the source with these rows, each changed an hour ago by the clock of the source. */
  private def table(connect: () => Connection, name: String, rows: (Int, String)*): Unit =
    sql(connect)(
      s"CREATE TABLE $name (id int PRIMARY KEY, name text, updated_at timestamptz NOT NULL)" +:
        rows.map { case (id, value) =>
          s"INSERT INTO $name VALUES ($id, '$value', now() - interval '1 hour')"
        }: _*
    )

  /** What the source says the time is. */
  private def clockOf(connect: () => Connection): Instant =
    Using.resource(connect()) { c =>
      Using.resource(c.createStatement()) { statement =>
        val rows = statement.executeQuery("SELECT clock_timestamp()")
        rows.next()
        rows.getObject(1, classOf[OffsetDateTime]).toInstant
      }
    }

  /**
   * Writes rows of the table, changed at a moment that the next batch of Bronze reads: the safety
   * margin before the now of the source, which the test then waits for the source to be past. The
   * clock is the source's, and never the test's (it steps on this machine).
   */
  private def written(connect: () => Connection, name: String, rows: (Int, String)*): Unit = {
    sql(connect)(rows.map { case (id, value) =>
      s"INSERT INTO $name VALUES ($id, '$value', clock_timestamp() - interval '$Margin seconds')"
    }: _*)
    val after = clockOf(connect).plusSeconds(Margin.toLong + 1)
    val deadline = System.nanoTime() + 2.minutes.toNanos
    while (!clockOf(connect).isAfter(after)) {
      if (System.nanoTime() > deadline) fail(s"the source never said that $after had passed")
      Thread.sleep(200)
    }
  }

  /**
   * A source that loads a table by its watermark, with a table of Silver keyed by `id`, whose
   * deletes are found by its keys unless `more` says otherwise.
   */
  private def changing(
      name: String,
      to: String = connection("sales_ro", pg.password("sales_ro"), url = pg.jdbcUrl("sales")),
      more: String = ByKeys
  ): Source =
    files.tableSource(
      newSourceId(),
      s"public.$name",
      to,
      load = s"{ mode: incremental, watermark: { column: updated_at, safety_margin: ${Margin}s } }",
      silver = Seq("id"),
      more = more
    )

  // ---------------------------------------------------------------------------------------------
  // The commands, and what they left
  // ---------------------------------------------------------------------------------------------

  private def reconcileArguments(of: Source, profile: Path = validProfile): Seq[String] =
    "reconcile-deletes" +: arguments(of, profile).tail

  /** One invocation in this JVM, which leaves it as it found it. */
  private def launch(args: Seq[String]): Ran = {
    val ran = command(Map.empty)(args: _*)
    SparkSession.getDefaultSession shouldBe empty
    ran
  }

  private def toBronze(of: Source, profile: Path = validProfile): Ran =
    launch(arguments(of, profile))

  private def toSilver(of: Source, profile: Path = validProfile): Ran =
    launch(arguments(of, profile) ++ Seq("--layer", "silver"))

  private def reconcile(of: Source, profile: Path = validProfile): Ran =
    launch(reconcileArguments(of, profile))

  /** A command that ended in 0, or the test fails with what it said. */
  private def ok(ran: Ran): Ran = {
    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    ran
  }

  /** What an invocation said on its error output that is no warning. */
  private def said(ran: Ran): Seq[String] = ran.errors.filterNot(_.startsWith("warning: "))

  /** The runs of a source into Silver, each with its kind and how it ended, as they started. */
  private def silverRuns(of: Source): Seq[(String, String, Option[String])] = asSuperuser { c =>
    query(
      c,
      "SELECT run_kind, status, error_class FROM control.ingestion_run " +
        "WHERE source_id = ? AND layer = 'silver' ORDER BY started_at",
      of.id.value
    ).map(row => (row(0), row(1), Option(row(2))))
  }

  /** The batches of a source in Silver, by their number, each with its kind and its status. */
  private def silverBatches(of: Source): Seq[(String, String, String)] = asSuperuser { c =>
    query(
      c,
      "SELECT batch_seq::text, run_kind, status FROM control.ingestion_batch " +
        "WHERE source_id = ? AND layer = 'silver' ORDER BY batch_seq",
      of.id.value
    ).map(row => (row(0), row(1), row(2)))
  }

  /** The rows of Silver of a source, each key with whether it is marked deleted. */
  private def silverOf(of: Source): Seq[(Int, Boolean)] = {
    val scratch = Files.createTempDirectory("reconcile-command-read-")
    val settings = LocalSparkSuite.baseConf(scratch, "reconcile-command-read") ++
      CoordinationStores.sparkSettings(
        CoordinationStores.settings(pg.jdbcUrl(CoordinationSchema.Database), pg)
      )
    val session = settings
      .foldLeft(SparkSession.builder()) { case (builder, (name, value)) =>
        builder.config(name, value)
      }
      .getOrCreate()
    try
      session.read
        .format("delta")
        .load(files.lake.resolve(s"silver/${of.id.value.replace('.', '/')}").toUri.toString)
        .select("id", "_is_deleted")
        .collect()
        .toSeq
        .map(row => (row.getInt(0), row.getBoolean(1)))
        .sorted
    finally {
      RunSession.close(session)
      LocalSparkSuite.deleteRecursively(scratch)
    }
  }

  private def batchName(of: Source, seq: Int): String = s"${of.id.value}/silver#$seq"

  // ---------------------------------------------------------------------------------------------
  // 0: a reconciliation, and nothing to reconcile
  // ---------------------------------------------------------------------------------------------

  test("in a process of its own, it marks what the source no longer has, and ends in 0") {
    table(() => ownerOfSales(), "rc_marked", (1, "a"), (2, "b"), (3, "c"))
    val source = changing("rc_marked")
    ok(toBronze(source))

    // Silver has nothing of the source yet: nothing to reconcile, and no batch.
    val first = ok(reconcile(source))
    first.out.trim should endWith(
      "found nothing to reconcile: Silver has no cursor of the source, since no batch of it was " +
        "committed there or its state was reset, and a run of the source into Silver comes " +
        "first. It ended well with no batch."
    )
    silverBatches(source) shouldBe empty

    ok(toSilver(source))
    sql(() => ownerOfSales())("DELETE FROM rc_marked WHERE id = 2")

    val log = files.newLog()
    val ended = CommandProcess.start(reconcileArguments(source), log).await()

    withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
    val printed = new String(Files.readAllBytes(log), UTF_8)
    printed should include(
      s"of ${source.id.value} reconciled the deletes of the source by the batch " +
        s"${batchName(source, 2)}: 2 keys of the source read, 1 row of Silver marked deleted or " +
        "brought back, into "
    )
    // One run: an invocation of one says nothing of itself.
    printed should not include "The invocation of"
    silverOf(source) shouldBe Seq((1, false), (2, true), (3, false))
    silverBatches(source) shouldBe
      Seq(("1", "regular", "COMMITTED"), ("2", "reconcile", "COMMITTED"))
    silverRuns(source) shouldBe Seq(
      ("reconcile", "SUCCEEDED", None),
      ("regular", "SUCCEEDED", None),
      ("reconcile", "SUCCEEDED", None)
    )

    // Again: the keys are read again, and nothing is marked.
    val again = ok(reconcile(source))
    again.out should include("2 keys of the source read, 0 rows of Silver marked deleted")
    // And a run into Silver has nothing new of Bronze: the cursor is where it was.
    ok(toSilver(source)).out should include("found nothing new")
  }

  // ---------------------------------------------------------------------------------------------
  // 4: what the engine refuses a reconciliation for
  // ---------------------------------------------------------------------------------------------

  test("a source whose deletes are not found by its keys ends in 4, with nothing planned") {
    table(() => ownerOfSales(), "rc_unsaid", (1, "a"))
    val source = changing("rc_unsaid", more = "")
    ok(toBronze(source))
    ok(toSilver(source))

    val refused = reconcile(source)

    withClue(refused.err)(refused.exit shouldBe Main.Exit.Permanent)
    said(refused).head should include(
      s"the deletes of ${source.id.value} are not found by its keys"
    )
    silverRuns(source).last shouldBe (("reconcile", "FAILED", Some("permanent")))
    silverBatches(source) shouldBe Seq(("1", "regular", "COMMITTED"))
  }

  // ---------------------------------------------------------------------------------------------
  // A batch that a run left planned: finished first, in the same invocation
  // ---------------------------------------------------------------------------------------------

  test("a batch of Silver that a run left is finished first: 5 while it sets too much apart") {
    table(() => ownerOfSales(), "rc_after", (1, "10"), (2, "20"))
    val typed = "columns: { name: { silver: { type: int } } }\n" +
      "quality: { max_rejected_ratio: 0.25 }\n" + ByKeys
    val source = changing("rc_after", more = typed)
    ok(toBronze(source))
    ok(toSilver(source))
    written(() => ownerOfSales(), "rc_after", (3, "30"), (4, "four"))
    ok(toBronze(source))
    // Half of the range is set apart, more than the source allows: it stays planned.
    toSilver(source).exit shouldBe Main.Exit.DataThreshold
    silverBatches(source).last shouldBe (("2", "regular", "PLANNED"))

    // The command finishes it first, as a run into Silver would, and the data is the same.
    val stopped = reconcile(source)

    withClue(stopped.err)(stopped.exit shouldBe Main.Exit.DataThreshold)
    said(stopped).head should include("failed (data)")
    silverRuns(source).last shouldBe (("reconcile", "FAILED", Some("data")))
    silverBatches(source).last shouldBe (("2", "regular", "PLANNED"))

    // Once the source allows it, the batch is committed by one run, and the next reconciles.
    sql(() => ownerOfSales())("DELETE FROM rc_after WHERE id = 1")
    val file = files.sources.resolve(s"${source.id.value}.yaml")
    val text = new String(Files.readAllBytes(file), UTF_8)
    Files.write(
      file,
      text.replace("max_rejected_ratio: 0.25", "max_rejected_ratio: 0.9").getBytes(UTF_8)
    )

    val done = ok(reconcile(source))

    val lines = done.out.linesIterator.toSeq
    lines should have size 3
    lines(0) should include(
      s"committed the batch ${batchName(source, 2)}: 2 rows read, 1 written, 1 rejected"
    )
    lines(1) should include(
      s"reconciled the deletes of the source by the batch ${batchName(source, 3)}: 3 keys of " +
        "the source read, 1 row of Silver marked deleted or brought back"
    )
    lines(2) shouldBe s"The invocation of ${source.id.value} made 2 runs and committed 2 batches."
    silverBatches(source) shouldBe Seq(
      ("1", "regular", "COMMITTED"),
      ("2", "regular", "COMMITTED"),
      ("3", "reconcile", "COMMITTED")
    )
    silverOf(source) shouldBe Seq((1, true), (2, false), (3, false))
  }

  // ---------------------------------------------------------------------------------------------
  // 2: beside a run into Silver of the same source, either way
  // ---------------------------------------------------------------------------------------------

  /**
   * Starts `args` in a process of its own, held once its write has shaped its rows; runs `beside`
   * in this JVM meanwhile; and lets the held process go.
   */
  private def held(
      args: Seq[String],
      batch: String
  )(beside: => Ran): (CommandProcess.Ended, Ran) = {
    val process = CommandProcess.start(
      Seq("--hold-after-shape", "--") ++ args,
      files.newLog(),
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    val ran =
      try {
        process.awaitPrinted(s"${HeldMain.heldAfterShape} $batch", 3.minutes)
        beside
      } finally process.letGo()
    (process.await(), ran)
  }

  test("beside a run into Silver of the same source, the one that comes second ends in 2") {
    table(() => ownerOfSales(), "rc_beside", (1, "a"), (2, "b"))
    val source = changing("rc_beside")
    ok(toBronze(source))
    ok(toSilver(source))
    sql(() => ownerOfSales())("DELETE FROM rc_beside WHERE id = 2")
    written(() => ownerOfSales(), "rc_beside", (3, "c"))
    ok(toBronze(source))

    // A reconciliation held in its write: the run into Silver is skipped, and reads nothing.
    val (reconciled, skipped) =
      held(reconcileArguments(source), batchName(source, 2))(toSilver(source))

    withClue(skipped.err)(skipped.exit shouldBe Main.Exit.SkippedLocked)
    skipped.out should include("was skipped: the run ")
    skipped.out should include("holds the lease of the source")
    withClue(reconciled.log)(reconciled.exit shouldBe Main.Exit.Ok)
    silverRuns(source).takeRight(2).map(run => (run._1, run._2)).toSet shouldBe
      Set("reconcile" -> "SUCCEEDED", "regular" -> "SKIPPED_LOCKED")

    // A run into Silver held in its write: the reconciliation is skipped, and reads nothing.
    val (merged, refused) =
      held(arguments(source) ++ Seq("--layer", "silver"), batchName(source, 3))(reconcile(source))

    withClue(refused.err)(refused.exit shouldBe Main.Exit.SkippedLocked)
    refused.out should include("holds the lease of the source")
    withClue(merged.log)(merged.exit shouldBe Main.Exit.Ok)
    silverRuns(source).takeRight(2).map(run => (run._1, run._2)).toSet shouldBe
      Set("regular" -> "SUCCEEDED", "reconcile" -> "SKIPPED_LOCKED")
    silverBatches(source) shouldBe Seq(
      ("1", "regular", "COMMITTED"),
      ("2", "reconcile", "COMMITTED"),
      ("3", "regular", "COMMITTED")
    )
    silverOf(source) shouldBe Seq((1, false), (2, true), (3, false))
  }

  // ---------------------------------------------------------------------------------------------
  // 3: the source cut while its keys are read; and the run into Silver after it
  // ---------------------------------------------------------------------------------------------

  test("a source cut while its keys are read ends in 3; a run into Silver then gives it up, in 0") {
    val server = proxied
    table(() => server.observe("sales_owner", "sales"), "rc_cut", (1, "a"), (2, "b"))
    val source = changing(
      "rc_cut",
      to = connection(
        "sales_ro",
        server.postgres.password("sales_ro"),
        url = server.faultyJdbcUrl("sales"),
        connect = "1s"
      )
    )
    ok(toBronze(source, hurried))
    ok(toSilver(source, hurried))
    sql(() => server.observe("sales_owner", "sales"))("DELETE FROM rc_cut WHERE id = 2")

    server.faulty.disable()
    val cut =
      try reconcile(source, hurried)
      finally server.faulty.enable()

    withClue(cut.err)(cut.exit shouldBe Main.Exit.Transient)
    said(cut).head should include(s"the source ${source.id.value}")
    // Planned, and nothing of it written.
    silverBatches(source).last shouldBe (("2", "reconcile", "PLANNED"))
    silverRuns(source).last shouldBe (("reconcile", "FAILED", Some("transient")))

    // A run into Silver reads Bronze, and nothing of the source: it gives the reconciliation up,
    // ends well with a warning, and its invocation goes on.
    val ran = ok(toSilver(source, hurried))

    ran.errors.filter(_.startsWith("warning: The run ")).loneElement should include(
      s"gave up the batch ${batchName(source, 2)}, with nothing of it written, and ended well"
    )
    ran.out.trim should endWith(
      s"The invocation of ${source.id.value} made 2 runs and committed 0 batches."
    )
    silverBatches(source).last shouldBe (("2", "reconcile", "ABANDONED"))
    silverOf(source) shouldBe Seq((1, false), (2, false))

    // The next reconciliation reads the keys anew, under the number after it.
    val done = ok(reconcile(source, hurried))
    done.out should include(s"by the batch ${batchName(source, 3)}")
    silverOf(source) shouldBe Seq((1, false), (2, true))
  }
}
