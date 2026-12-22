package lakehouse.ingestion.it.cli

import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.{Main, Stop}
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.DeploymentFiles
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `expire-quarantine` as it is deployed (ADR-0035; discovery §17, P12.4): the
 * records that the quarantine of a source has kept for longer than the source says, deleted
 * beside the commands that write it, with what it says and the code that it ends in.
 *
 * The commands are in this JVM, through `Main.run`, each with the session that it opens for
 * itself, which is that of a run: what they left is read from the directories of their tables
 * and from the control plane. A record is as old as the run that rejected it said, which here
 * is now: a source that keeps one for a second is how these tests have one that is old enough.
 * What an expiry does at each of its points is in `ExpirationSpec`.
 */
final class ExpireQuarantineCommandSpec extends AnyFunSuite with Matchers with ControlPlaneSuite {
  import ExpireQuarantineCommandSpec._

  private lazy val files = new DeploymentFiles(pg, Files.createTempDirectory("expire-command-"))
  import files.{arguments, drop}

  override def afterAll(): Unit =
    try files.close()
    finally super.afterAll()

  private def nameOf(of: Source): String = s"_quarantine/bronze/${of.id.value}"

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

  /** A command of a source of the deployment, and what it said that is no warning of a profile. */
  private def ran(command: String, of: Source, more: String*): Ran = {
    val ended =
      lakehouse.ingestion.it.support.ControlPlaneSchema
        .command(Map.empty)(Seq(command) ++ arguments(of, files.validProfile).tail ++ more: _*)
    ended.copy(err = ended.errors.filterNot(_.startsWith("warning: ")).map(_ + "\n").mkString)
  }

  private def ok(ended: Ran): Ran = {
    withClue(ended.err)(ended.exit shouldBe Main.Exit.Ok)
    ended.err shouldBe empty
    ended
  }

  /** A source that rejected one record of each of `batches` files, and keeps one as `keeps` says. */
  private def rejecting(batches: Int, keeps: Option[String] = None): Source = {
    val of = files.fileSource(newSourceId(), rejected = Some("0.9"))
    (1 to batches).foreach { n =>
      drop(of, s"f$n.csv", s"id,name\n$n,a\n9$n,b,one value too many\n")
      ok(ran("run", of))
    }
    keeping(of, keeps)
  }

  /** The source, saying for how long its quarantine keeps a record: its file, written again. */
  private def keeping(of: Source, keeps: Option[String]): Source =
    files.fileSource(of.id, rejected = Some("0.9"), quarantine = keeps.map(k => s"retention: $k"))

  /** The expiries that the control plane has of a source, the first first, as it says them. */
  private def expiriesOf(of: Source): Seq[Seq[String]] = asSuperuser { c =>
    query(
      c,
      """SELECT r.layer, r.status, r.expire_table,
        |       coalesce(d.rows_deleted::text, 'none')
        |  FROM control.ingestion_run r LEFT JOIN control.deletion_result d USING (run_id)
        | WHERE r.source_id = ? AND r.run_kind = 'expire'
        | ORDER BY r.started_at, r.run_id""".stripMargin,
      of.id.value
    )
  }

  /** Runs the expiry of a source until it deletes: until its records are old enough. */
  private def expiredOf(of: Source): Ran = {
    val deadline = System.nanoTime() + 2.minutes.toNanos
    var last = ok(ran("expire-quarantine", of))
    while (!last.out.contains(" deleted ") && System.nanoTime() < deadline) {
      Thread.sleep(500)
      last = ok(ran("expire-quarantine", of))
    }
    last
  }

  test(
    "expire-quarantine deletes the records that the quarantine of a source has kept for " +
      "longer than the source says, in Bronze unless said, and a vacuum of it goes after"
  ) {
    val of = rejecting(batches = 2)
    val table = tableOf(of)
    val before = operationsOf(table)

    // A source keeps a record for a week unless it says another: there is nothing to delete.
    val nothing = ok(ran("expire-quarantine", of))
    nothing.lines.loneLine should fullyMatch regex
      s"The run \\S+ found nothing to delete in ${nameOf(of)}, at file:\\S+: it has no record " +
      "that was rejected before \\S+, which is 7d ago, for how long its source keeps one " +
      "\\(quarantine\\.retention\\)\\."
    operationsOf(table) shouldBe before
    expiriesOf(of) shouldBe Seq(Seq("bronze", "SUCCEEDED", nameOf(of), "none"))

    // The source says a second, and so does the next expiry: the configuration of its run.
    val deleted = expiredOf(keeping(of, Some("1s")))
    deleted.lines.loneLine should fullyMatch regex
      s"The run \\S+ deleted 2 records from ${nameOf(of)}, at file:\\S+, in its version " +
      s"${before.size}: those that were rejected before \\S+, which is 1s ago, for how long " +
      "its source keeps one \\(quarantine\\.retention\\)\\. They are in the files that the " +
      "table had until a vacuum of it \\(vacuum --quarantine\\) that comes 7d after this, " +
      "which is for how long the table keeps a file\\."
    operationsOf(table) shouldBe before :+ "DELETE"
    expiriesOf(of).last shouldBe Seq("bronze", "SUCCEEDED", nameOf(of), "2")
    // What `quarantine` shows of the source is what is left: nothing.
    ok(ran("quarantine", of)).out should not include "f1.csv"

    // The vacuum of the quarantine that goes after: its files are not old enough yet.
    ok(ran("vacuum", of, "--quarantine")).lines.loneLine should include("found nothing to delete")
    // And the source goes on, and sets a record apart in the table as before.
    drop(of, "f3.csv", "id,name\n3,a\n93,b,one value too many\n")
    ok(ran("run", of))
    operationsOf(table) shouldBe before ++ Seq("DELETE", "VACUUM START", "VACUUM END", "WRITE")
  }

  test("a quarantine that is not there has nothing to expire: 0, and its run ends well") {
    val of = files.fileSource(newSourceId())
    drop(of, "f1.csv", "id,name\n1,a\n")
    ok(ran("run", of))

    ok(ran("expire-quarantine", of)).lines.loneLine should fullyMatch regex
      s"The run \\S+ found no table at file:\\S+: ${nameOf(of)} has had no record set apart " +
      "in it, and there is nothing to delete\\."

    expiriesOf(of) shouldBe Seq(Seq("bronze", "SUCCEEDED", nameOf(of), "none"))
    Files.exists(tableOf(of)) shouldBe false
  }

  test(
    "an expiry of a quarantine whose lease a vacuum of it holds, or another expiry, is " +
      "skipped, and so is a vacuum for an expiry: 2, and each says the kind of the run"
  ) {
    val of = rejecting(batches = 1)
    ok(ran("expire-quarantine", of))
    ok(ran("vacuum", of, "--quarantine"))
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
    def skipped(command: String, more: String*): String = {
      val ended = ran(command, of, more: _*)
      ended.exit shouldBe Main.Exit.SkippedLocked
      ended.err shouldBe empty
      ended.lines.loneLine
    }

    held(Some(last("vacuum"))) shouldBe 1
    skipped("expire-quarantine") should fullyMatch regex
      s"The run \\S+ of ${of.id.value} was skipped: the run ${last("vacuum")}, a vacuum of " +
      s"the table, holds the lease of the compaction of ${nameOf(of)} until \\S+, unless it " +
      "is renewed\\. An expiry of a quarantine, a vacuum of it and a compaction of it run one " +
      "at a time\\. Nothing was deleted\\."
    held(Some(last("expire"))) shouldBe 1
    skipped("expire-quarantine") should include(
      s"the run ${last("expire")}, an expiry of the table, holds the lease"
    )
    skipped("vacuum", "--quarantine") should fullyMatch regex
      s"The run \\S+ of ${of.id.value} was skipped: the run ${last("expire")}, an expiry of " +
      s"the table, holds the lease of the compaction of ${nameOf(of)} until \\S+, unless it " +
      "is renewed\\. A vacuum and a compaction of a table run one at a time, and so do two " +
      "vacuums of it, whichever of its sources asked for them, and so do a vacuum of a " +
      "quarantine and an expiry of its records\\. Nothing was deleted\\."
    skipped("compact", "--quarantine") should include(
      s"the run ${last("expire")}, an expiry of the table, holds the lease"
    )
    // The runs of the source are not kept out by it: the lease of their sequence is another.
    drop(of, "f2.csv", "id,name\n2,a\n92,b,one value too many\n")
    ok(ran("run", of))

    operationsOf(tableOf(of)) shouldBe log :+ "WRITE"
    expiriesOf(of).map(_(1)) shouldBe Seq("SUCCEEDED", "SKIPPED_LOCKED", "SKIPPED_LOCKED")
    // Once it is given up, the records expire.
    held(None) shouldBe 1
    ok(ran("expire-quarantine", of))
  }

  test("a signal before the expiry ends in 128 + the signal, with nothing deleted and no run") {
    val of = rejecting(batches = 1, keeps = Some("1s"))
    val log = operationsOf(tableOf(of))
    val (out, err) = (new ByteArrayOutputStream, new ByteArrayOutputStream)

    val exit = Main.run(
      Seq("expire-quarantine") ++ arguments(of).tail,
      new PrintStream(out, true, "UTF-8"),
      new PrintStream(err, true, "UTF-8"),
      Map.empty[String, String].get,
      new Stop { override def requested: Option[Int] = Some(15) }
    )

    exit shouldBe 143
    out.toString("UTF-8") shouldBe empty
    err.toString("UTF-8").linesIterator.filterNot(_.startsWith("warning: ")).toSeq shouldBe
      Seq("error: SIGTERM came before the expiry. Nothing was deleted.")
    expiriesOf(of) shouldBe empty
    operationsOf(tableOf(of)) shouldBe log
  }
}

object ExpireQuarantineCommandSpec {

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
