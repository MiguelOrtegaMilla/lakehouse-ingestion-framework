package lakehouse.ingestion.it.cli

import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.{Main, RunSession, Stop}
import lakehouse.ingestion.core.config.{ConfigLoader, Source}
import lakehouse.ingestion.core.control.{LeaseTiming, RunEnd}
import lakehouse.ingestion.engine.control.LeasedRun
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{DeploymentFiles, TakenAtItsWord}
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `vacuum` as it is deployed (ADR-0034; discovery §17, P12.3): the files that the
 * table of a source has no longer, deleted once it has kept them for its time, beside the
 * commands that write it, with what it says and the code that it ends in; and what it would
 * delete, said with nothing deleted.
 *
 * The commands are in this JVM, through `Main.run`, each with the session that it opens for
 * itself, which is that of a run: what they left is read from the directories of their tables
 * and from the control plane. The time that a table keeps its files for is the table's, set as
 * whoever owns it sets it, with a statement of SQL in a session of the profile. What a vacuum
 * does at each of its points is in `VacuumSpec`.
 */
final class VacuumCommandSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with ControlPlaneSuite {

  import VacuumCommandSpec._

  private lazy val files = new DeploymentFiles(pg, Files.createTempDirectory("vacuum-command-"))
  import files.{arguments, drop}

  /** A profile whose vacuums take the clocks to differ by a second, for tables that keep two. */
  private lazy val shortMargin: Path = files.profileFile(vacuum = Some("{ guard_margin: 1s }"))

  override def afterAll(): Unit =
    try files.close()
    finally super.afterAll()

  private def nameOf(of: Source): String = s"bronze/${of.id.value.replace('.', '/')}"

  private def tableOf(of: Source): Path = files.lake.resolve(nameOf(of))

  /** The operation of each commit of a table, in their order, as the files of its log say them. */
  private def operationsOf(table: Path): Seq[String] =
    Using
      .resource(Files.list(table.resolve("_delta_log")))(
        _.iterator.asScala.filter(_.getFileName.toString.endsWith(".json")).toVector.sorted
      )
      .map { commit =>
        val info = Files.readAllLines(commit, UTF_8).asScala.head
        Operation.findFirstMatchIn(info).map(_.group(1)).getOrElse(info)
      }

  /** The files of data that the directory of a table holds, whether a commit names them or not. */
  private def dataFilesIn(table: Path): Seq[String] =
    Using.resource(Files.list(table))(
      _.iterator.asScala.map(_.getFileName.toString).filter(_.endsWith(".parquet")).toVector.sorted
    )

  /** A command of a source of the deployment, and what it said that is no warning of a profile. */
  private def ran(profile: Path, command: String, of: Source, more: String*): Ran = {
    val ended = lakehouse.ingestion.it.support.ControlPlaneSchema
      .command(Map.empty)(Seq(command) ++ arguments(of, profile).tail ++ more: _*)
    ended.copy(err = ended.errors.filterNot(_.startsWith("warning: ")).map(_ + "\n").mkString)
  }

  /** As `ran`, with the warnings that the command gives of what it found, and not of a profile. */
  private def ranWhole(profile: Path, command: String, of: Source, more: String*): Ran =
    lakehouse.ingestion.it.support.ControlPlaneSchema
      .command(Map.empty)(Seq(command) ++ arguments(of, profile).tail ++ more: _*)

  private def ok(ended: Ran): Ran = {
    withClue(ended.err)(ended.exit shouldBe Main.Exit.Ok)
    ended.err shouldBe empty
    ended
  }

  /**
   * A source of files with two batches in its table of Bronze that a compaction wrote again as
   * one file: the table has two files no longer, and keeps them for a week.
   */
  private def compacted(): Source = {
    val of = files.fileSource(newSourceId())
    (1 to 2).foreach { n =>
      drop(of, s"f$n.csv", s"id,name\n$n,a\n")
      ok(ran(files.validProfile, "run", of))
    }
    ok(ran(files.validProfile, "compact", of))
    dataFilesIn(tableOf(of)) should have size 3
    of
  }

  /**
   * Has the table of a source keep a file that it has no longer for two seconds, as whoever
   * owns the table says it: a statement of SQL in a session of the profile, whose commit goes
   * through the LogStore as any other. The engine sets it for no table.
   */
  private def keepsForTwoSeconds(of: Source): Unit = {
    val profile = ConfigLoader.loadProfile(files.validProfile).value.value
    val session = RunSession.open(RunSession.settings(profile, of.id))
    try
      session.sql(
        s"ALTER TABLE delta.`${tableOf(of).toUri}` SET TBLPROPERTIES " +
          "('delta.deletedFileRetentionDuration' = 'interval 2 seconds')"
      ): Unit
    finally RunSession.close(session)
  }

  /** The vacuums that the control plane has of a source, the first first, as it says them. */
  private def vacuumsOf(of: Source): Seq[Seq[String]] = asSuperuser { c =>
    query(
      c,
      """SELECT layer, status, vacuum_table,
        |       coalesce(vacuumed #>> '{start,files_to_delete}', 'none'),
        |       coalesce(vacuumed #>> '{end,files_deleted}', 'none'),
        |       coalesce(error_class, 'none'), coalesce(kept_for_run::text, 'none')
        |  FROM control.ingestion_run
        | WHERE source_id = ? AND run_kind = 'vacuum' ORDER BY started_at, run_id""".stripMargin,
      of.id.value
    )
  }

  /** Runs the dry run of a vacuum until it gives `paths`: until the files are old enough. */
  private def dryRunOf(of: Source, paths: Int): Ran = {
    val deadline = System.nanoTime() + 2.minutes.toNanos
    var last = ranWhole(shortMargin, "vacuum", of, "--dry-run")
    while (last.lines.size != paths && System.nanoTime() < deadline) {
      Thread.sleep(500)
      last = ranWhole(shortMargin, "vacuum", of, "--dry-run")
    }
    withClue(last.err)(last.lines should have size paths.toLong)
    last
  }

  test(
    "vacuum deletes the files that the table of a source has had no longer for the time that " +
      "it keeps them, in Bronze unless said, and --dry-run says them and deletes nothing"
  ) {
    val of = compacted()
    val table = tableOf(of)
    val before = operationsOf(table)
    before.last shouldBe "OPTIMIZE"

    // A table keeps its files for a week unless it says another: there is nothing to delete.
    val nothing = ok(ran(files.validProfile, "vacuum", of))
    nothing.lines.loneLine should fullyMatch regex
      s"The run \\S+ found nothing to delete in ${nameOf(of)}, at file:\\S+: it has no file " +
      "that it has not had for 7d, which is what it keeps one for; its commits are the " +
      s"versions ${before.size + 1} and ${before.size + 2}\\. Its log has a checkpoint of " +
      s"version ${before.size + 2} and the commits from " +
      "version 0 on, and \\d+ temporary files of its commits were collected\\. " +
      // Before anything else, in a commit of its own (ADR-0037 §2).
      s"The state of ${of.id}/bronze under its batch #\\d+ was saved in the table, at its " +
      s"version ${before.size}, from the commit of that batch\\."
    operationsOf(table) shouldBe before ++ Seq("Manual Update", "VACUUM START", "VACUUM END")
    dataFilesIn(table) should have size 3
    // A quarantine that is not there has nothing to vacuum, and no run of it is left running.
    ok(ran(files.validProfile, "vacuum", of, "--quarantine")).lines.loneLine should
      include("found no table at")

    keepsForTwoSeconds(of)
    // Less than the margin of the profile, five minutes unless it says another: no vacuum.
    val refused = ran(files.validProfile, "vacuum", of)
    refused.exit shouldBe Main.Exit.Permanent
    refused.out shouldBe empty
    refused.errors.loneLine should (
      startWith("error: the run ") and include(s"deleted nothing in ${nameOf(of)}") and
        include(
          "for 2s (delta.deletedFileRetentionDuration), which is less than " +
            "vacuum.guard_margin, 5m"
        )
    )
    dataFilesIn(table) should have size 3
    val recorded = vacuumsOf(of)
    val log = operationsOf(table)

    // What a vacuum would delete: each path on a line of the standard output, and what is said
    // of them on the error output. No run, no commit, and every file where it was.
    val dry = dryRunOf(of, paths = 2)
    dry.exit shouldBe Main.Exit.Ok
    dry.lines.foreach(_ should (startWith("file:") and endWith(".parquet")))
    dry.lines.map(line => line.substring(line.lastIndexOf('/') + 1)).foreach { name =>
      dataFilesIn(table) should contain(name)
    }
    val told = dry.errors.filterNot(_.startsWith("warning: "))
    told should have size 2
    told.head should startWith("The paths that follow, on the standard output, are those of")
    told(1) should fullyMatch regex
      s"A vacuum of ${nameOf(of)}, at file:\\S+, would delete 2 paths now: the files that the " +
      "table has not had for 2s, which is what it keeps one for, those as old that no commit " +
      "of it names, and the directories that they leave empty\\. Nothing was deleted, and " +
      "nothing was recorded\\."
    vacuumsOf(of) shouldBe recorded
    operationsOf(table) shouldBe log
    dataFilesIn(table) should have size 3

    val vacuumed = ok(ran(shortMargin, "vacuum", of))

    vacuumed.lines.loneLine should fullyMatch regex
      s"The run \\S+ vacuumed ${nameOf(of)}, at file:\\S+: 2 files \\(\\d+ bytes\\) deleted, " +
      "which the table had not had for 2s, which is what it keeps one for; its commits are " +
      "the versions \\d+ and \\d+\\. Its log has a checkpoint of version \\d+ and the " +
      "commits from version 0 on, and \\d+ temporary files of its commits were collected\\."
    dataFilesIn(table) should have size 1
    operationsOf(table).takeRight(2) shouldBe Seq("VACUUM START", "VACUUM END")
    vacuumsOf(of) shouldBe Seq(
      Seq("bronze", "SUCCEEDED", nameOf(of), "0", "0", "none", "none"),
      // That of its quarantine, which is not there: a run that ended well, and says no commit.
      Seq(
        "bronze",
        "SUCCEEDED",
        s"_quarantine/bronze/${of.id.value}",
        "none",
        "none",
        "none",
        "none"
      ),
      Seq("bronze", "FAILED", nameOf(of), "none", "none", "permanent", "none"),
      Seq("bronze", "SUCCEEDED", nameOf(of), "2", "2", "none", "none")
    )
    // Nothing is left for a dry run to say, and the runs of the source go on.
    val after = dryRunOf(of, paths = 0)
    after.errors.filterNot(_.startsWith("warning: ")).loneLine should
      include("would delete 0 paths now")
    drop(of, "f3.csv", "id,name\n3,a\n")
    ok(ran(files.validProfile, "run", of)).out should include("committed the batch")
  }

  test(
    "a vacuum of a table whose lease a compaction holds, or another vacuum, is skipped, and so " +
      "is a compaction for a vacuum: 2, and each says the kind of the run that holds it"
  ) {
    val of = compacted()
    ok(ran(files.validProfile, "vacuum", of))
    def last(kind: String): String = asSuperuser { c =>
      query(
        c,
        "SELECT run_id::text FROM control.ingestion_run WHERE source_id = ? AND run_kind = ? " +
          "AND status = 'SUCCEEDED' ORDER BY started_at DESC LIMIT 1",
        of.id.value,
        kind
      ).head.head
    }
    // Another run holds the lease of the compaction of the table: its row, taken again.
    def held(by: Option[String]): Int = asSuperuser { c =>
      update(
        c,
        by.fold(
          "UPDATE control.source_lease SET holder_run_id = NULL, instance_id = NULL, " +
            "acquired_at = NULL, expires_at = NULL WHERE lease_key LIKE ?"
        )(run =>
          s"UPDATE control.source_lease SET holder_run_id = '$run', instance_id = 'host:1:0', " +
            "epoch = epoch + 1, acquired_at = now(), expires_at = now() + interval '2 minutes' " +
            "WHERE lease_key LIKE ?"
        ),
        s"compaction:%/${nameOf(of)}"
      )
    }
    val log = operationsOf(tableOf(of))
    def skippedFor(holder: String, kind: String, command: String): org.scalatest.Assertion = {
      val skipped = ran(files.validProfile, command, of)
      skipped.exit shouldBe Main.Exit.SkippedLocked
      skipped.err shouldBe empty
      val said = skipped.lines.loneLine
      if (command == "vacuum")
        said should fullyMatch regex
          s"The run \\S+ of ${of.id.value} was skipped: the run $holder, a $kind of the " +
          s"table, holds the lease of the compaction of ${nameOf(of)} until \\S+, unless it is " +
          "renewed\\. A vacuum and a compaction of a table run one at a time, and so do two " +
          "vacuums of it, whichever of its sources asked for them\\. Nothing was deleted\\."
      else
        said should fullyMatch regex
          s"The run \\S+ of ${of.id.value} was skipped: the run $holder, a vacuum of the " +
          s"table, holds the lease of the compaction of ${nameOf(of)} until \\S+, unless it is " +
          "renewed\\. One compaction of a table runs at a time, whichever of its sources " +
          "asked for it, and none beside a vacuum of it\\. Nothing was compacted\\."
    }

    held(Some(last("compact"))) shouldBe 1
    skippedFor(last("compact"), "compaction", "vacuum")
    held(Some(last("vacuum"))) shouldBe 1
    skippedFor(last("vacuum"), "vacuum", "vacuum")
    skippedFor(last("vacuum"), "vacuum", "compact")
    // The runs of the source are not kept out by it: the lease of their sequence is another.
    drop(of, "f3.csv", "id,name\n3,a\n")
    ok(ran(files.validProfile, "run", of))

    operationsOf(tableOf(of)) shouldBe log :+ "WRITE"
    vacuumsOf(of).map(_(1)) shouldBe Seq("SUCCEEDED", "SKIPPED_LOCKED", "SKIPPED_LOCKED")
    // Once it is given up, the table is vacuumed.
    held(None) shouldBe 1
    ok(ran(files.validProfile, "vacuum", of))
  }

  test(
    "a vacuum deletes nothing while a run that writes its table has been in flight for longer " +
      "than the table keeps a file: 3, with the run said, and its dry run warns of it"
  ) {
    val of = compacted()
    val table = tableOf(of)
    keepsForTwoSeconds(of)
    dryRunOf(of, paths = 2)
    // A run of the source into Bronze, in the middle of its batch for longer than that.
    val writer = LeasedRun
      .open(database, starting(of), versionOf(of), LeaseTiming(2.minutes), TakenAtItsWord)
      .value
    // By the clock of the control plane, which is the one that the guard goes by.
    def longEnough: Boolean = database.run { c =>
      query(
        c,
        "SELECT (started_at < now() - interval '2 seconds')::text " +
          "FROM control.ingestion_run WHERE run_id = ?",
        writer.start.id.uuid
      )
    } == Seq(Seq("true"))
    val deadline = System.nanoTime() + 30.seconds.toNanos
    while (!longEnough && System.nanoTime() < deadline) Thread.sleep(100)
    longEnough shouldBe true

    val kept = ran(shortMargin, "vacuum", of)

    kept.exit shouldBe Main.Exit.Transient
    kept.out shouldBe empty
    kept.errors.loneLine should (
      startWith("error: the run ") and include(s"deleted nothing in ${nameOf(of)}") and
        include(s"the run ${writer.start.id} of ${of.id.value} (regular) writes the table") and
        include(s"It holds the lease of ${of.id.value}/bronze")
    )
    dataFilesIn(table) should have size 3
    operationsOf(table) should not contain "VACUUM START"
    vacuumsOf(of) shouldBe Seq(
      Seq("bronze", "FAILED", nameOf(of), "none", "none", "transient", writer.start.id.toString)
    )
    // Its dry run says the files all the same, and that a vacuum would delete none of them.
    val dry = dryRunOf(of, paths = 2)
    dry.errors.filter(_.startsWith("warning: a vacuum would delete nothing now")).loneLine should
      include(s"the run ${writer.start.id} of ${of.id.value} (regular) writes the table")

    // Once that run has ended, the vacuum that is asked for again deletes them.
    writer.finish(RunEnd.Succeeded()) shouldBe true
    ok(ran(shortMargin, "vacuum", of)).lines.loneLine should include("2 files")
    dataFilesIn(table) should have size 1
  }

  test("a signal before the vacuum ends in 128 + the signal, with nothing deleted and no run") {
    val of = compacted()
    val log = operationsOf(tableOf(of))
    val (out, err) = (new ByteArrayOutputStream, new ByteArrayOutputStream)

    val exit = Main.run(
      Seq("vacuum") ++ arguments(of).tail,
      new PrintStream(out, true, "UTF-8"),
      new PrintStream(err, true, "UTF-8"),
      Map.empty[String, String].get,
      new Stop { override def requested: Option[Int] = Some(15) }
    )

    exit shouldBe 143
    out.toString("UTF-8") shouldBe empty
    err.toString("UTF-8").linesIterator.filterNot(_.startsWith("warning: ")).toSeq shouldBe
      Seq("error: SIGTERM came before the vacuum. Nothing was deleted.")
    vacuumsOf(of) shouldBe empty
    operationsOf(tableOf(of)) shouldBe log
  }
}

object VacuumCommandSpec {

  /** The operation of a commit, in the line that says what the commit is. */
  private val Operation = """"operation":"([^"]*)"""".r

  /** The one line of what a command said. */
  implicit private class Lines(private val lines: Seq[String]) extends AnyVal {
    def loneLine: String = {
      require(lines.size == 1, s"not one line: ${lines.mkString(" | ")}")
      lines.head
    }
  }
}
