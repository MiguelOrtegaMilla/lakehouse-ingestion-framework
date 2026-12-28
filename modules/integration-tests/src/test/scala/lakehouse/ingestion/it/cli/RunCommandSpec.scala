package lakehouse.ingestion.it.cli

import java.io.{ByteArrayOutputStream, PrintStream}
import java.net.ServerSocket
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.TimeZone
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.GZIPOutputStream

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.{Main, RunSession, Stop}
import lakehouse.ingestion.core.config.{Profile, Source}
import lakehouse.ingestion.core.control.{Layer, LeaseKey, LeaseTiming}
import lakehouse.ingestion.engine.control.LeasedRun
import lakehouse.ingestion.engine.files.FileSourceConnector
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{
  CommandProcess,
  DeploymentFiles,
  HeldMain,
  LocalSparkSuite,
  TakenAtItsWord
}
import org.apache.spark.sql.SparkSession
import org.scalatest.LoneElement
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

/**
 * The command `run` from end to end, as an orchestrator starts it: a profile and the sources of
 * a deployment in files, a control plane that `migrate` made, a lake and a landing zone on disk,
 * and the exit code as all that it says to whoever started it (discovery §14.1).
 *
 * The command opens its own Spark session and stops it, so this suite holds none: what a run
 * left is asked of the control plane, and of the log of its table on disk. What the engine does
 * with a batch is tested by the suites of the engine; here, that the command puts it together
 * as they do, and ends in the code of what happened.
 *
 * The runs are in this JVM, through `Main.run`, but for the last test: a process of its own,
 * which ends with the code by `sys.exit`, as a deployment sees it.
 */
final class RunCommandSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with Eventually
    with ControlPlaneSuite
    with RunCommandQueries
    with CommandLedger {

  private lazy val files = new DeploymentFiles(pg, Files.createTempDirectory("run-command-"))
  override protected def deployment: DeploymentFiles = files
  import files.{arguments, connection, drop, profileFile, validProfile}

  override def afterAll(): Unit =
    try files.close()
    finally super.afterAll()

  /** A source of CSV files of its own, among the sources of the deployment. */
  private def fileSource(rejected: Option[String] = None): Source =
    files.fileSource(newSourceId(), rejected)

  /** One run of a source, in this JVM, with an environment that has nothing in it. */
  private def launch(of: Source, profile: Path = validProfile): Ran = {
    val ran = command(Map.empty)(arguments(of, profile): _*)
    // The command leaves the JVM as it found it.
    SparkSession.getDefaultSession shouldBe empty
    ran
  }

  private def logOf(of: Source): Path =
    files.lake.resolve(s"bronze/${of.id.value.replace('.', '/')}/_delta_log")

  /** The commits in the log of the table of Bronze of a source. */
  private def commitsOf(of: Source): Seq[String] =
    if (!Files.isDirectory(logOf(of))) Nil
    else
      Using.resource(Files.list(logOf(of)))(
        _.iterator.asScala.map(_.getFileName.toString).filter(_.endsWith(".json")).toVector.sorted
      )

  /**
   * How many commits of the table of Bronze of a source add a file: those of the rows of its
   * batches. A batch makes other commits to its table, which add none (ADR-0037).
   */
  private def rowsCommittedTo(of: Source): Int =
    commitsOf(of).count { commit =>
      Files.readAllLines(logOf(of).resolve(commit), UTF_8).asScala.exists(_.startsWith("{\"add\":"))
    }

  private def closedPort(): Int = Using.resource(new ServerSocket(0))(_.getLocalPort)

  // ---------------------------------------------------------------------------------------------

  test("a run takes the new files of a source to Bronze and ends in 0; the next writes nothing") {
    val returns = fileSource()
    drop(returns, "a.csv", "id,amount\n1,10\n2,20\n")

    val first = launch(returns)

    withClue(first.err)(first.exit shouldBe Main.Exit.Ok)
    first.out should include(s"of ${returns.id.value} committed the batch")
    first.out should include("2 rows read, 2 written, 0 rejected")
    said(first) shouldBe empty
    batchesOf(returns) shouldBe Seq("1" -> "COMMITTED")
    rowsCommittedTo(returns) shouldBe 1

    val second = launch(returns)

    withClue(second.err)(second.exit shouldBe Main.Exit.Ok)
    second.out should include("found nothing new, and ended well with no batch")
    batchesOf(returns) shouldBe Seq("1" -> "COMMITTED")
    rowsCommittedTo(returns) shouldBe 1
    runsOf(returns) shouldBe Seq("SUCCEEDED" -> None, "SUCCEEDED" -> None)
    rowsWritten(returns) shouldBe Seq("2", "0")
    assertLedger(returns)
  }

  test("a run takes a table of a database to Bronze, in UTC whatever zone its JVM started in") {
    Using.resource(pg.connect("sales_owner", "sales")) { c =>
      Using.resource(c.createStatement()) { statement =>
        statement.execute("CREATE TABLE visits (id int, seen timestamp, seen_at timestamptz)")
        // Half past two of the night that the clocks of Madrid go back: an hour that is twice.
        statement.execute(
          "INSERT INTO visits VALUES (1, '2026-10-25 02:30:00', '2026-10-25 02:30:00+02')"
        ): Unit
      }
    }
    val visits = files.tableSource(
      newSourceId(),
      "public.visits",
      connection("sales_ro", pg.password("sales_ro"), url = pg.jdbcUrl("sales"))
    )
    val started = TimeZone.getDefault
    TimeZone.setDefault(TimeZone.getTimeZone("Europe/Madrid"))

    val (ran, zone) =
      try {
        val ran = launch(visits)
        (ran, TimeZone.getDefault.getID)
      } finally TimeZone.setDefault(started)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    ran.out should include(s"of ${visits.id.value} committed the batch")
    ran.out should include("1 rows read, 1 written, 0 rejected")
    said(ran) shouldBe empty
    // The command set the JVM to UTC before it connected to anything.
    zone shouldBe "UTC"
    batchesOf(visits) shouldBe Seq("1" -> "COMMITTED")
    rowsWritten(visits) shouldBe Seq("1")

    // A time without a zone is taken as UTC, and one with its zone is the moment that it is.
    val read = LocalSparkSuite
      .baseConf(Files.createTempDirectory("run-command-read-"), "run-command-read")
      .foldLeft(SparkSession.builder()) { case (builder, (key, value)) =>
        builder.config(key, value)
      }
      .getOrCreate()
    val row =
      try
        read.read
          .format("delta")
          .load(files.lake.resolve(s"bronze/${visits.id.value.replace('.', '/')}").toUri.toString)
          .head()
      finally RunSession.close(read)
    row.getTimestamp(row.fieldIndex("seen")).toInstant shouldBe
      Instant.parse("2026-10-25T02:30:00Z")
    row.getTimestamp(row.fieldIndex("seen_at")).toInstant shouldBe
      Instant.parse("2026-10-25T00:30:00Z")
  }

  test("a run of a source whose lease another run holds ends in 2, and does nothing") {
    val returns = fileSource()
    drop(returns, "a.csv", "id\n1\n")
    val holder =
      LeasedRun
        .open(
          database,
          starting(returns),
          versionOf(returns),
          LeaseTiming(2.minutes),
          TakenAtItsWord
        )
        .value

    val ran =
      try launch(returns)
      finally holder.close()

    withClue(ran.err)(ran.exit shouldBe Main.Exit.SkippedLocked)
    ran.out should include(s"was skipped: the run ${holder.start.id} holds the lease of the source")
    said(ran) shouldBe empty
    batchesOf(returns) shouldBe empty
    commitsOf(returns) shouldBe empty
  }

  test("more rejected records than the source allows end in 5, with nothing committed") {
    val returns = fileSource()
    drop(returns, "a.csv", "id,amount\n1,10\n2,20,extra\n")

    val ran = launch(returns)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.DataThreshold)
    said(ran).head should include("failed (data)")
    ran.out shouldBe empty
    batchesOf(returns) shouldBe Seq("1" -> "PLANNED")
    rowsCommittedTo(returns) shouldBe 0
    runsOf(returns) shouldBe Seq("FAILED" -> Some("data"))
  }

  test("a run that fails for good ends in 4: data with a column of the engine's") {
    val returns = fileSource()
    drop(returns, "a.csv", "id,_run_id\n1,x\n")

    val ran = launch(returns)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Permanent)
    said(ran).head should (include("failed (permanent)") and include("_run_id"))
    commitsOf(returns) shouldBe empty
    runsOf(returns) shouldBe Seq("FAILED" -> Some("permanent"))
  }

  // A column that the table of a source does not have (ADR-0025): names that a line is not to
  // write as they are, one with a mark of the direction of the text in it.
  private val Marked = "nota\u202Ex"
  private val MarkedShown = "nota\\u{202E}x"

  test("a run whose batch adds columns to its table ends in 0, and says them on its line") {
    val returns = fileSource()
    drop(returns, "a.csv", "id,amount\n1,10\n")
    withClue(launch(returns).err)(batchesOf(returns) shouldBe Seq("1" -> "COMMITTED"))

    drop(returns, "b.csv", s"id,amount,año,$Marked\n2,20,1990,y\n")
    val ran = launch(returns)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    ran.out should include(s"of ${returns.id.value} committed the batch")
    ran.out should include(
      s" What its source changed of the table: added año (STRING), $MarkedShown (STRING)."
    )
    ran.out should not include "\u202E"
    said(ran) shouldBe empty
    batchesOf(returns) shouldBe Seq("1" -> "COMMITTED", "2" -> "COMMITTED")
    rowsCommittedTo(returns) shouldBe 2

    // A batch that changes nothing of its table says nothing of it.
    drop(returns, "c.csv", s"id,amount,año,$Marked\n3,30,1991,z\n")
    val third = launch(returns)
    withClue(third.err)(third.exit shouldBe Main.Exit.Ok)
    third.out should not include "What its source changed"
    assertLedger(returns)
  }

  test("a column that the policy of its source refuses ends in 4, with the file and ways on") {
    val returns = files.fileSource(newSourceId(), schema = Some("on_new_column: fail"))
    drop(returns, "a.csv", "id,amount\n1,10\n")
    withClue(launch(returns).err)(batchesOf(returns) shouldBe Seq("1" -> "COMMITTED"))

    drop(returns, "b.csv", s"id,amount,$Marked\n2,20,y\n")
    val ran = launch(returns)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Permanent)
    val failed = said(ran).loneElement
    failed should include("failed (permanent)")
    failed should include(s"the column $MarkedShown (STRING) of the file ")
    failed should include("b.csv is not in the table")
    failed should include("schema.on_new_column: fail")
    // The ways on: the policy, a rename, and the file out of the landing zone.
    failed should include("once the policy of the source takes it (schema)")
    failed should include("schema.renames")
    failed should include("the file is taken out of its landing zone")
    ran.err should not include "\u202E"
    ran.out shouldBe empty
    batchesOf(returns) shouldBe Seq("1" -> "COMMITTED", "2" -> "PLANNED")
    rowsCommittedTo(returns) shouldBe 1
    runsOf(returns).last shouldBe ("FAILED" -> Some("permanent"))

    // The policy changed, the same command takes the batch that waits.
    files.fileSource(returns.id, schema = Some("on_new_column: add"))
    val again = launch(returns)
    withClue(again.err)(again.exit shouldBe Main.Exit.Ok)
    again.out should include(s"added $MarkedShown (STRING).")
    batchesOf(returns) shouldBe Seq("1" -> "COMMITTED", "2" -> "COMMITTED")
    assertLedger(returns)
  }

  test("a control plane that is not there ends in 3, and nothing is started") {
    val returns = fileSource()
    drop(returns, "a.csv", "id\n1\n")
    val nowhere = profileFile(control =
      connection(
        Engine,
        pg.password(Engine),
        url = s"jdbc:postgresql://127.0.0.1:${closedPort()}/$Database",
        connect = "1s"
      )
    )

    val ran = launch(returns, nowhere)

    ran.exit shouldBe Main.Exit.Transient
    said(ran).head should (startWith("error: the control plane") and include("08001"))
    said(ran).last shouldBe "Nothing was run."
    runsOf(returns) shouldBe empty
  }

  test("a coordination database that is not there ends in 3, and nothing is run") {
    val returns = fileSource()
    drop(returns, "a.csv", "id\n1\n")
    val nowhere = profileFile(coordination =
      connection(
        "ingest_coordination",
        pg.password("ingest_coordination"),
        url = s"jdbc:postgresql://127.0.0.1:${closedPort()}/$Database",
        connect = "1s"
      )
    )

    val ran = launch(returns, nowhere)

    ran.exit shouldBe Main.Exit.Transient
    said(ran).head should startWith("error: the coordination database cannot be used")
    said(ran)(1) should (startWith("error: the coordination database said: ") and
      include("SQLState 08001"))
    said(ran).last shouldBe "Nothing was run."
    runsOf(returns) shouldBe empty
    commitsOf(returns) shouldBe empty
  }

  test("a coordination database that refuses the password of its role ends in 4") {
    val returns = fileSource()
    drop(returns, "a.csv", "id\n1\n")
    val refused = profileFile(coordination =
      connection("ingest_coordination", "not-the-password-7c1d", connect = "1s")
    )

    val ran = launch(returns, refused)

    ran.exit shouldBe Main.Exit.Permanent
    said(ran).head should startWith("error: the coordination database cannot be used")
    said(ran)(1) shouldBe "error: the coordination database said: FATAL: password " +
      "authentication failed for user \"ingest_coordination\" (SQLState 28P01)"
    (ran.out + ran.err) should not include "not-the-password-7c1d"
    runsOf(returns) shouldBe empty
  }

  test("a setting from outside the profile that would have Delta forget transactions ends in 4") {
    val returns = fileSource()
    drop(returns, "a.csv", "id\n1\n")
    val key = Profile.TransactionRetentionDefault

    // A system property of the JVM: Spark reads every spark.* of them into its configuration.
    System.setProperty(key, "interval 1 day")
    val ran =
      try launch(returns)
      finally System.clearProperty(key): Unit

    ran.exit shouldBe Main.Exit.Permanent
    said(ran).head shouldBe s"error: the Spark session has $key from outside the profile " +
      "(spark-defaults.conf, a system property of the JVM, or --conf), and it would give " +
      "every table that Delta makes the property delta.setTransactionRetentionDuration. Delta " +
      "would then forget the batches written to a table before that time, and a replay would " +
      "write such a batch again: no table of the engine may have it"
    said(ran).last shouldBe "Nothing was run."
    runsOf(returns) shouldBe empty
    commitsOf(returns) shouldBe empty
  }

  test("a setting from outside the profile that a MERGE of Silver sets for itself ends in 4") {
    val returns = fileSource()
    drop(returns, "a.csv", "id\n1\n")
    // Public in Delta, to label commits with: from spark-defaults.conf it is in every session.
    val key = Profile.EngineSpark.CommitUserMetadata

    System.setProperty(key, "team-x")
    val ran =
      try launch(returns)
      finally System.clearProperty(key): Unit

    // Refused when the session opens, as any run is, and not by the MERGE of a later run into
    // Silver, which would end in 70 and blame another write in the session.
    ran.exit shouldBe Main.Exit.Permanent
    said(ran).head shouldBe s"error: the Spark session has $key from outside the profile " +
      "(spark-defaults.conf, a system property of the JVM, or --conf), and it is set by the " +
      "engine, for the time of each MERGE of Silver alone, which has no option for what its " +
      "commit says of itself, the run and the batch that made it: a session that has it " +
      "already has every MERGE refused"
    said(ran).last shouldBe "Nothing was run."
    runsOf(returns) shouldBe empty
    commitsOf(returns) shouldBe empty
  }

  test("a process of its own ends with the code of its run, by sys.exit") {
    val returns = fileSource()
    drop(returns, "a.csv", "id\n1\n2\n")
    val rejecting = fileSource()
    drop(rejecting, "a.csv", "id\n1\n1,2\n")

    val (ingested, ingestedLog) = process(returns)
    withClue(ingestedLog)(ingested shouldBe Main.Exit.Ok)
    batchesOf(returns) shouldBe Seq("1" -> "COMMITTED")
    rowsWritten(returns) shouldBe Seq("2")

    val (dataFailure, failureLog) = process(rejecting)
    withClue(failureLog)(dataFailure shouldBe Main.Exit.DataThreshold)
    runsOf(rejecting) shouldBe Seq("FAILED" -> Some("data"))
  }

  test(
    "as it is deployed, a batch read as it was planned, in a dialect that its source no longer " +
      "says, is warned of on the error output alone"
  ) {
    val asPlanned = "the batch is read as it was planned"
    val orders = fileSource(rejected = Some("0.5"))
    // Of commas: two records, and one with a value too many. Read with `;`, three records of one
    // column, `id,name`, and none set apart.
    drop(orders, "a.csv", "id,name\n1,ann\n2,bea\n3,cy,extra\n")
    // The run dies once its records set apart are written: the batch stays planned, with commas.
    val dies: FaultHooks = (point, _) =>
      if (point == FaultPoint.AfterQuarantineWrite)
        throw new IllegalStateException("the run dies after its quarantine")
    val (out, err) = (new ByteArrayOutputStream, new ByteArrayOutputStream)
    val exit = Main.run(
      arguments(orders),
      new PrintStream(out, true, "UTF-8"),
      new PrintStream(err, true, "UTF-8"),
      Map.empty[String, String].get,
      hooks = dies
    )
    withClue(err.toString("UTF-8"))(exit shouldBe Main.Exit.Internal)
    batchesOf(orders) shouldBe Seq("1" -> "PLANNED")

    // The source says `;` now, and the batch is run again by a process of its own, which logs as
    // the application's configuration says.
    files.fileSource(orders.id, rejected = Some("0.5"), options = """, csv: { delimiter: ";" }""")
    val (output, errors) = (files.newLog(), files.newLog())
    val ended = CommandProcess
      .start(arguments(orders), output, errors = Some(errors), classpath = CommandProcess.Deployed)
      .await()

    val logged = Files.readAllLines(errors, UTF_8).asScala.toSeq
    val printed = Files.readAllLines(output, UTF_8).asScala.toSeq
    withClue(logged.takeRight(30).mkString("\n"))(ended.exit shouldBe Main.Exit.Ok)
    // Read as it was planned, with commas: two rows, beside the record set apart before. The run
    // after it, of the same invocation, finds nothing new.
    batchesOf(orders) shouldBe Seq("1" -> "COMMITTED")
    rowsWritten(orders) shouldBe Seq("2", "0")
    printed.exists(_.contains("committed the batch")) shouldBe true
    // The warning is the connector's, as the application logs, with what to do in either case:
    // the batch committed, as the run that warns of it commits it, and the batch still planned,
    // if that run fails before its commit.
    val warned = CommandProcess.loggedIn(errors).filter(_.message.contains(asPlanned)).loneElement
    CommandProcess.printedIn(errors).filter(_.contains(asPlanned)) shouldBe empty
    warned.level shouldBe "WARN"
    warned.logger shouldBe classOf[FileSourceConnector].getName
    warned.message should include(s"${orders.id.value}: $asPlanned, as ")
    warned.message should include("reprocess it (reprocess)")
    warned.message should include("give it up (abandon-batch)")
    printed.filter(_.contains(asPlanned)) shouldBe empty
    assertLedger(orders)
  }

  test("a file of JSON in gzip that opens to a line of a gigabyte ends in 4, and not for memory") {
    // About a megabyte on disk, and one line of 2^30 characters once it is decompressed: what
    // a run held whole, in a process with less memory than that, until the lines were looked at
    // before Spark reads them (P8.11).
    val bombed = files.fileSource(newSourceId(), format = "json")
    val path = files.directoryOf(bombed.id).resolve("a.json.gz")
    Using.resource(new GZIPOutputStream(Files.newOutputStream(path), 1 << 16)) { out =>
      val chunk = Array.fill[Byte](1 << 20)('x'.toByte)
      out.write("[\"".getBytes(UTF_8))
      (1 to 1024).foreach(_ => out.write(chunk))
      out.write("\"]".getBytes(UTF_8))
    }
    Files.setLastModifiedTime(path, FileTime.from(Instant.now().minusSeconds(3600)))
    Files.size(path) should be < (8L << 20)

    val log = files.newLog()
    val ended = CommandProcess.start(arguments(bombed), log, heap = "768m").await()
    withClue(ended.log)(ended.exit shouldBe Main.Exit.Permanent)
    ended.log should include("'a.json.gz' line_too_long: its first line is longer than")
    // Without the look, the process ran out of memory at each read of the file, and survived
    // it by chance: a file that failed each of its reads, "from scala.MatchError".
    Files.readAllLines(log, UTF_8).asScala.filter(_.contains("OutOfMemoryError")) shouldBe empty
    runsOf(bombed) shouldBe Seq("FAILED" -> Some("permanent"))
    batchesOf(bombed) shouldBe Seq("1" -> "PLANNED")
  }

  /** One run of a source in a JVM of its own: its exit code, and the end of what it printed. */
  private def process(of: Source): (Int, String) = {
    val ended = CommandProcess.start(arguments(of), files.newLog()).await()
    (ended.exit, ended.log)
  }

  // ---------------------------------------------------------------------------------------------
  // A chain of runs, and what stops it (discovery §17, P6.10)
  // ---------------------------------------------------------------------------------------------

  test(
    "a run that fails with what nothing classified ends in 70, as internal, its lease given up"
  ) {
    val returns = fileSource()
    drop(returns, "a.csv", "id,amount\n1,10\n")
    // A mistake of the application, after the batch is planned: nothing classifies it.
    val mistaken: FaultHooks = (point, _) =>
      if (point == FaultPoint.AfterPlan)
        throw new IllegalStateException("a mistake that holds what it was handed: s3cr3t")
    val (out, err) = (new ByteArrayOutputStream, new ByteArrayOutputStream)
    val exit = Main.run(
      arguments(returns),
      new PrintStream(out, true, "UTF-8"),
      new PrintStream(err, true, "UTF-8"),
      Map.empty[String, String].get,
      hooks = mistaken
    )
    val ran = Ran(exit, out.toString("UTF-8"), err.toString("UTF-8"))

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Internal)
    said(ran).head should (include("failed (internal)") and include(
      "java.lang.IllegalStateException at "
    ))
    ran.err should not include "s3cr3t"
    runsOf(returns) shouldBe Seq("FAILED" -> Some("internal"))
    holderOf(returns) shouldBe None
    batchesOf(returns) shouldBe Seq("1" -> "PLANNED")

    // The lease is free: the next invocation runs the batch that was left, at once.
    val next = launch(returns)
    withClue(next.err)(next.exit shouldBe Main.Exit.Ok)
    batchesOf(returns) shouldBe Seq("1" -> "COMMITTED")
    assertLedger(returns)
  }

  /** A source of files of one record each, of which one batch takes one. */
  private def oneAtATime(count: Int): Source = {
    val source = files.fileSource(newSourceId(), options = ", max_files_per_batch: 1")
    (1 to count).foreach(n => drop(source, f"f$n%02d.csv", s"id\n$n\n"))
    source
  }

  /** One invocation in this JVM, asked to stop as `stop` says, with options after the source. */
  private def invoke(of: Source, stop: Stop = Stop.Never, options: Seq[String] = Nil): Ran = {
    val (out, err) = (new ByteArrayOutputStream, new ByteArrayOutputStream)
    val exit = Main.run(
      arguments(of) ++ options,
      new PrintStream(out, true, "UTF-8"),
      new PrintStream(err, true, "UTF-8"),
      Map.empty[String, String].get,
      stop
    )
    Ran(exit, out.toString("UTF-8"), err.toString("UTF-8"))
  }

  private def committedOf(of: Source): Int = batchesOf(of).count(_._2 == "COMMITTED")

  private def takenFiles(of: Source): Seq[String] = asSuperuser { c =>
    query(
      c,
      "SELECT path FROM control.processed_file WHERE source_id = ? AND status = 'TAKEN' ORDER BY 1",
      of.id.value
    ).map(_.head.split('/').last)
  }

  /** Has the lease of a source run out, if a run holds it. */
  private def expireLease(of: Source): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
        "WHERE lease_key = ? AND holder_run_id IS NOT NULL",
      LeaseKey.of(of.id, Layer.Bronze).value
    ): Unit
  }

  test("an invocation runs its source again while the batch it committed says there is more") {
    val chained = oneAtATime(3)
    // Before the second run, a producer leaves a file that is complete already: it was not
    // there at the first plan, which counted three, so it is the next invocation's.
    val asked = new AtomicInteger
    val leaving = new Stop {
      override def requested: Option[Int] = {
        if (asked.incrementAndGet() == 2) drop(chained, "late.csv", "id\n4\n"): Unit
        None
      }
    }

    val ran = invoke(chained, leaving)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    ran.lines.count(_.contains("committed the batch")) shouldBe 3
    ran.lines.last shouldBe
      s"The invocation of ${chained.id.value} made 3 runs and committed 3 batches."
    batchesOf(chained) shouldBe Seq("1" -> "COMMITTED", "2" -> "COMMITTED", "3" -> "COMMITTED")
    // Each a run of its own, with its lease given up.
    runsOf(chained) shouldBe Seq.fill(3)("SUCCEEDED" -> None)
    takenFiles(chained) should not contain "late.csv"

    val next = invoke(chained)
    withClue(next.err)(next.exit shouldBe Main.Exit.Ok)
    takenFiles(chained) should contain("late.csv")
  }

  /** A file of CSV of the source in gzip, cut short: what a copy that stopped halfway leaves. */
  private def dropCutGzip(of: Source, name: String): Path = {
    val whole = new ByteArrayOutputStream
    Using.resource(new GZIPOutputStream(whole)) {
      _.write(("id\n" + (1 to 2000).mkString("\n")).getBytes(UTF_8))
    }
    val path = files.directoryOf(of.id).resolve(name)
    Files.write(path, whole.toByteArray.take(whole.size / 2))
    Files.setLastModifiedTime(path, FileTime.from(Instant.now().minusSeconds(3600)))
  }

  test("a file that cannot be read stops its source in 4, naming it, by default") {
    val stopped = fileSource()
    drop(stopped, "a.csv", "id,amount\n1,10\n")
    dropCutGzip(stopped, "b.csv.gz")

    val ran = invoke(stopped)

    ran.exit shouldBe Main.Exit.Permanent
    said(ran).loneElement should include("'b.csv.gz' unreadable: it failed each of 3 reads")
    batchesOf(stopped) shouldBe Seq("1" -> "PLANNED")
    assertLedger(stopped)
  }

  test("under skip, a file that cannot be read is a warning, and the invocation takes the rest") {
    val skipping = files.fileSource(newSourceId(), options = ", on_unreadable_file: skip")
    drop(skipping, "a.csv", "id\n1\n")
    dropCutGzip(skipping, "b.csv.gz")
    drop(skipping, "c.csv", "id\n3\n")

    val ran = invoke(skipping)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    // One warning for the file, beside those of the deployment, and nothing that is an error.
    ran.errors.filter(_.contains(" skipped ")).loneElement should (
      startWith("warning: ") and
        include("skipped 'b.csv.gz', which cannot be read: unreadable: it failed each of 3 reads")
    )
    // And what became of the batch.
    said(ran).loneElement should include(
      s"gave up the batch ${skipping.id.value}/bronze#1, and recorded its file as FAILED"
    )
    // The run that skipped, and the one that took the rest, in one invocation.
    ran.lines.last shouldBe
      s"The invocation of ${skipping.id.value} made 2 runs and committed 1 batch."
    batchesOf(skipping) shouldBe Seq("1" -> "ABANDONED", "2" -> "COMMITTED")
    runsOf(skipping) shouldBe Seq("SUCCEEDED" -> None, "SUCCEEDED" -> None)
    asSuperuser { c =>
      query(
        c,
        "SELECT path, status FROM control.processed_file WHERE source_id = ? ORDER BY 1",
        skipping.id.value
      )
    }.map(row => row(0).split('/').last -> row(1)) shouldBe
      Seq("a.csv" -> "TAKEN", "b.csv.gz" -> "FAILED", "c.csv" -> "TAKEN")
    assertLedger(skipping)

    // The next invocation has nothing new: the file stays recorded, and is not taken again.
    val next = invoke(skipping)
    withClue(next.err)(next.exit shouldBe Main.Exit.Ok)
    next.out should include("found nothing new")
  }

  test(
    "a value longer than the bound ends in 4, or is skipped, and its text is in no row nor output"
  ) {
    // A quote that is not closed, and the rest of the file after it, longer than the bound:
    // what univocity says of it has what it parsed, which Spark logs, and nothing else may keep.
    val held = "PERSON-UNCLOSED"
    def unclosed(of: Source): Unit =
      drop(
        of,
        "b.csv",
        s"id,v\n2,\"$held " + "x" * FileSourceConnector.MaxValueLength + s" $held-END\n3,y\n"
      ): Unit
    // Every text of the control plane that a run, a batch or a file of the source keeps.
    def kept(of: Source): Seq[String] = asSuperuser { c =>
      Seq(
        "SELECT coalesce(error_message, '') FROM control.ingestion_run WHERE source_id = ?",
        "SELECT coalesce(abandon_reason, '') || ' ' || coalesce(abandon_detail::text, '') " +
          "FROM control.ingestion_batch WHERE source_id = ?",
        "SELECT coalesce(error, '') FROM control.processed_file WHERE source_id = ?"
      ).flatMap(sql => query(c, sql, of.id.value).map(_.head))
    }
    def holdsNothing(ran: Ran, of: Source): Unit = {
      (ran.out + ran.err) should not include held
      (ran.out + ran.err) should not include "content parsed"
      kept(of).filter(_.contains(held)) shouldBe empty
      kept(of).filter(_.contains("content parsed")) shouldBe empty: Unit
    }

    val stopped = fileSource()
    drop(stopped, "a.csv", "id,v\n1,x\n")
    unclosed(stopped)
    val failed = invoke(stopped)
    withClue(failed.err)(failed.exit shouldBe Main.Exit.Permanent)
    said(failed).loneElement should include("'b.csv' unreadable: a value of it")
    runsOf(stopped) shouldBe Seq("FAILED" -> Some("permanent"))
    kept(stopped).exists(_.contains("a value of it, or a name of its header")) shouldBe true
    holdsNothing(failed, stopped)

    val skipping = files.fileSource(newSourceId(), options = ", on_unreadable_file: skip")
    drop(skipping, "a.csv", "id,v\n1,x\n")
    unclosed(skipping)
    val ran = invoke(skipping)
    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    batchesOf(skipping) shouldBe Seq("1" -> "ABANDONED", "2" -> "COMMITTED")
    kept(skipping).count(_.contains("a value of it, or a name of its header")) should be >= 1
    holdsNothing(ran, skipping)
    assertLedger(skipping)
  }

  test("a file that is not of its encoding ends in 4, or under skip is a warning with what to do") {
    // Of ISO-8859-1, under sources that say nothing of their encoding: UTF-8.
    def dropLatin1(of: Source): Unit = {
      val path = files.directoryOf(of.id).resolve("b.csv")
      Files.write(path, "id,name\n2,Peña\n".getBytes("ISO-8859-1"))
      Files.setLastModifiedTime(path, FileTime.from(Instant.now().minusSeconds(3600))): Unit
    }
    val why =
      "not_of_its_encoding: the byte at offset 12 of the file, in line 2, is not of UTF-8"

    val stopped = fileSource()
    drop(stopped, "a.csv", "id,name\n1,ann\n")
    dropLatin1(stopped)
    val ran = invoke(stopped)
    ran.exit shouldBe Main.Exit.Permanent
    said(ran).loneElement should (
      include(s"'b.csv' $why") and include("correct connector.csv.encoding")
    )
    batchesOf(stopped) shouldBe Seq("1" -> "PLANNED")
    assertLedger(stopped)

    val skipping = files.fileSource(newSourceId(), options = ", on_unreadable_file: skip")
    drop(skipping, "a.csv", "id,name\n1,ann\n")
    dropLatin1(skipping)
    val skipped = invoke(skipping)
    withClue(skipped.err)(skipped.exit shouldBe Main.Exit.Ok)
    skipped.errors.filter(_.contains(" skipped ")).loneElement should (
      startWith("warning: ") and
        include(
          s"skipped 'b.csv', which cannot be read: $why. To have it taken again, correct "
        ) and
        include("connector.csv.encoding") and
        include("touch the file")
    )
    batchesOf(skipping) shouldBe Seq("1" -> "ABANDONED", "2" -> "COMMITTED")
    assertLedger(skipping)
  }

  test("--max-batches stops the chain where it says, and the next invocation goes on") {
    val limited = oneAtATime(3)

    val first = invoke(limited, options = Seq("--max-batches", "2"))

    withClue(first.err)(first.exit shouldBe Main.Exit.Ok)
    first.lines.last shouldBe s"The invocation of ${limited.id.value} made 2 runs and " +
      "committed 2 batches: it stopped at --max-batches 2, and the source has more."
    committedOf(limited) shouldBe 2

    val rest = invoke(limited)
    withClue(rest.err)(rest.exit shouldBe Main.Exit.Ok)
    committedOf(limited) shouldBe 3
    takenFiles(limited) shouldBe Seq("f01.csv", "f02.csv", "f03.csv")
  }

  test("a stop asked during a run lets the run finish, and no other start") {
    val stopped = oneAtATime(3)
    val asked = new AtomicInteger
    // Asked before each run: nothing before the first, SIGTERM before the second.
    val afterOne = new Stop {
      override def requested: Option[Int] = Option.when(asked.getAndIncrement() > 0)(15)
    }

    val ran = invoke(stopped, afterOne)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    ran.lines.last shouldBe s"The invocation of ${stopped.id.value} made 1 run and committed " +
      "1 batch: SIGTERM asked it to stop, and no other run was started."
    batchesOf(stopped) shouldBe Seq("1" -> "COMMITTED")
  }

  test("a stop asked before the first run ends in 128 + the signal, with nothing run") {
    val never = oneAtATime(1)
    val now = new Stop { override def requested: Option[Int] = Some(2) }

    val ran = invoke(never, now)

    ran.exit shouldBe 130
    said(ran).last shouldBe "error: SIGINT came before the first run. Nothing was run."
    runsOf(never) shouldBe empty
  }

  Seq("TERM", "INT").foreach { signal =>
    test(s"a real SIG$signal lets the batch in course finish, and starts no other") {
      val source = oneAtATime(8)
      val process = CommandProcess.start(arguments(source), files.newLog())
      eventually(timeout(Span(120, Seconds))) {
        committedOf(source) should be >= 1
      }

      process.signal(signal)
      val ended = process.await()

      withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
      ended.log should include(s"SIG$signal received: the batch in course finishes")
      ended.log should include(s"SIG$signal asked it to stop, and no other run was started")
      // Every batch that was started is committed, and the source has files left.
      batchesOf(source).map(_._2).distinct shouldBe Seq("COMMITTED")
      committedOf(source) should be < 8
    }
  }

  test("a second signal ends the process at once, and the next invocation finishes the rest") {
    val source = oneAtATime(8)
    // The batch in course is held where it is, so that both signals find a batch with work left,
    // whatever the machine. A first signal that comes once a run has committed its batch ends the
    // chain there, and the second then finds a process that is ending by itself, in the code of
    // its last run: with nothing in course there is nothing for it to end.
    val process = CommandProcess.start(
      Seq("--hold", FaultPoint.AfterCounts.name, "--") ++ arguments(source),
      files.newLog(),
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    process.awaitPrinted(HeldMain.heldAt(FaultPoint.AfterCounts), 120.seconds)

    // The second once the first is taken: two of a kind that come before the first is delivered
    // are one signal, and the process would end well, as the first asks.
    process.signal("TERM")
    process.awaitPrinted("SIGTERM received", 30.seconds)
    process.signal("TERM")
    val ended = process.await()

    withClue(ended.log)(ended.exit shouldBe 143)
    // What it left, its batch planned and its lease held, is the next run's to finish.
    batchesOf(source) shouldBe Seq("1" -> "PLANNED")
    expireLease(source)
    val rest = invoke(source)
    withClue(rest.err)(rest.exit shouldBe Main.Exit.Ok)
    batchesOf(source).map(_._2).distinct shouldBe Seq("COMMITTED")
    takenFiles(source) shouldBe (1 to 8).map(n => f"f$n%02d.csv")
    assertLedger(source)
  }

  test("a signal before the first run ends the process in 128 + the signal, with nothing run") {
    val source = oneAtATime(1)
    val process = CommandProcess.start(arguments(source), files.newLog())

    process.signal("TERM")
    val ended = process.await()

    ended.exit shouldBe 143
    runsOf(source) shouldBe empty
  }
}
