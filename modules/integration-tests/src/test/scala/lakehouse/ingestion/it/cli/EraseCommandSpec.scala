package lakehouse.ingestion.it.cli

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{Loaded, Source}
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CapturedLogs, DeploymentFiles}
import org.apache.logging.log4j.Level
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `erase` as it is deployed (ADR-0035; discovery §17, P12.4): the rows of the keys
 * of a file, deleted from the tables of a source beside the commands that write them, with what
 * it says, what it never says, and the code that it ends in.
 *
 * The commands are in this JVM, through `Main.run`, each with the session that it opens for
 * itself, which is that of a run: what they left is asked of the control plane and of the
 * command itself, whose dry run says how many rows of the keys each table has. What an erasure
 * does at each of its points, and under its leases, is in `ErasureSpec`.
 */
final class EraseCommandSpec extends AnyFunSuite with Matchers with ControlPlaneSuite {
  import EraseCommandSpec._

  private lazy val files = new DeploymentFiles(pg, Files.createTempDirectory("erase-command-"))
  import files.{arguments, drop}

  override def afterAll(): Unit =
    try files.close()
    finally super.afterAll()

  /** A source of files with a table of Silver, whose key is `keys`. */
  private def merged(keys: String = "id", columns: String = ""): Source = {
    val id = newSourceId()
    Files.createDirectories(files.directoryOf(id))
    val text =
      s"""id: $id
         |connector: { type: file, path: ${files.directoryOf(id).getFileName}, format: csv }
         |load: { mode: new_files }
         |keys: [$keys]
         |${if (columns.isEmpty) "" else s"columns: { $columns }"}
         |targets:
         |  bronze: { table: bronze/${id.value.replace('.', '/')} }
         |  silver: { table: silver/${id.value.replace('.', '/')} }
         |""".stripMargin
    Files.write(files.sources.resolve(s"$id.yaml"), text.getBytes(UTF_8))
    Source.load(s"$id.yaml", text) match {
      case Right(Loaded(source, _)) => source
      case Left(errors) => fail(errors.toChain.toList.map(_.message).mkString("; "))
    }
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

  private def keysFile(text: String): Path =
    Files.write(Files.createTempFile("keys-", ".csv"), text.getBytes(UTF_8))

  /** The erasures that the control plane has of a source, the first first, as it says them. */
  private def erasuresOf(of: Source): Seq[Seq[String]] = asSuperuser { c =>
    query(
      c,
      """SELECT r.status, r.layer, r.reason, r.erasure_keys::text,
        |       (SELECT count(*) FROM control.deletion d WHERE d.run_id = r.run_id)::text,
        |       (SELECT coalesce(sum(d.rows_deleted), 0)
        |          FROM control.deletion_result d WHERE d.run_id = r.run_id)::text
        |  FROM control.ingestion_run r
        | WHERE r.source_id = ? AND r.run_kind = 'erase'
        | ORDER BY r.started_at, r.run_id""".stripMargin,
      of.id.value
    )
  }

  private def nameOf(of: Source, layer: String): String =
    s"$layer/${of.id.value.replace('.', '/')}"

  test(
    "erase deletes the rows of the keys of a file from the tables of a source, says how many " +
      "and never a key, and records who asked for it and why; its dry run deletes nothing"
  ) {
    val of = merged()
    drop(of, "f1.csv", s"id,amount\n$Anna,10\n$Bob,20\n")
    ok(ran("run", of))
    drop(of, "f2.csv", s"id,amount\n$Anna,11\n")
    ok(ran("run", of))
    ok(ran("run", of, "--layer", "silver"))
    val keys = keysFile(s"id\n$Anna\n")
    def would(rows: String): String =
      s"An erasure of 1 key of ${of.id} would delete now: $rows. It holds no lease, and is no " +
        "run: an erasure deletes what the tables have when it comes, and nothing while a batch " +
        "of the source is planned or its Silver is behind its Bronze. Nothing was deleted."

    // The dry run: how many rows of the key each table has, and no run of it anywhere. What
    // is logged meanwhile, at every level, is heard, and kept where it has the key.
    val ((dry, erased), heard) = CapturedLogs.everything(Level.ALL)(_.contains(Anna)) {
      (
        ok(ran("erase", of, "--keys-file", keys.toString, "--dry-run")),
        ok(ran("erase", of, "--keys-file", keys.toString, "--reason", "the request 2026-118"))
      )
    }
    dry.lines.loneLine shouldBe
      would(s"1 row from ${nameOf(of, "silver")}, 2 rows from ${nameOf(of, "bronze")}")
    val said = erased.lines.loneLine
    said should fullyMatch regex
      s"The run \\S+ erased 1 key of ${of.id}: 1 row from ${nameOf(of, "silver")}, in its " +
      "version \\d+: they are in the files that the table had until a vacuum of it that comes " +
      "7d after this, and the least and greatest values of its key in its log until one that " +
      s"comes 30d after; 2 rows from ${nameOf(of, "bronze")}, in its version \\d+: .*\\. The " +
      "staging of the source was swept \\(0 files\\)\\. The records that Bronze rejected of " +
      "the source are text that was not read as a row, which no key tells: they are deleted " +
      "once they are 7d old \\(quarantine\\.retention\\), by expire-quarantine --source " +
      // Before the checkpoint of each table, the state of its sequence (ADR-0037 §2).
      s"${of.id}\\. The state of ${of.id}/silver under its batch #\\d+ was saved in the " +
      "table, at its version \\d+, from the commit of that batch\\. The state of " +
      s"${of.id}/bronze under its batch #\\d+ was saved in the table, at its version " +
      "\\d+, from the commit of that batch\\."
    // Neither output has the key, of the dry run or of the erasure, and no line of the log.
    (dry.out + dry.err + erased.out + erased.err) should not include Anna
    heard.events should be > 0L
    heard.kept.map(_.message.take(300)) shouldBe empty
    // The run is an action of an operator on the source: who and why, how many keys, and what
    // it did in each of the two tables that are there.
    // The dry run before it is none.
    erasuresOf(of) shouldBe
      Seq(Seq("SUCCEEDED", "bronze", "the request 2026-118", "1", "2", "3"))

    // The tables have no row of the key, and the other is where it was.
    ok(ran("erase", of, "--keys-file", keys.toString, "--dry-run")).lines.loneLine shouldBe
      would(s"0 rows from ${nameOf(of, "silver")}, 0 rows from ${nameOf(of, "bronze")}")
    ok(ran("erase", of, "--keys-file", keysFile(s"id\n$Bob\n").toString, "--dry-run")).out should
      include(s"1 row from ${nameOf(of, "silver")}, 1 row from ${nameOf(of, "bronze")}")
    // An erasure of a key that no table has ends well, and deletes nothing.
    ok(
      ran("erase", of, "--keys-file", keys.toString, "--reason", "the request 2026-118")
    ).out should
      (include(s"${nameOf(of, "silver")} has no row of them") and
        include(s"${nameOf(of, "bronze")} has no row of them"))
    // And the source goes on, into both of its tables.
    drop(of, "f3.csv", s"id,amount\n$Bob,21\n")
    ok(ran("run", of))
    ok(ran("run", of, "--layer", "silver")).out should include("1 written")
  }

  test("erase deletes nothing while the Silver of its source is behind, and says what to run: 3") {
    val of = merged()
    drop(of, "f1.csv", s"id,amount\n$Anna,10\n")
    ok(ran("run", of))
    val keys = keysFile(s"id\n$Anna\n").toString

    val behind = ran("erase", of, "--keys-file", keys, "--reason", "the request 2026-119")

    behind.exit shouldBe Main.Exit.Transient
    behind.out shouldBe empty
    behind.errors.loneLine should (startWith("error: the sequence of Silver of") and
      include("has no state") and include(s"run --source ${of.id} --layer silver") and
      include("This run deleted nothing") and not include Anna)
    erasuresOf(of) shouldBe Seq(Seq("FAILED", "bronze", "the request 2026-119", "1", "0", "0"))

    // What it says to run, and then the erasure.
    ok(ran("run", of, "--layer", "silver"))
    ok(ran("erase", of, "--keys-file", keys, "--reason", "the request 2026-119")).out should
      include(s"1 row from ${nameOf(of, "bronze")}")
  }

  test("erase refuses a key that is not written exactly as its column has it, by its line: 4") {
    // Silver reads the key as a decimal of two digits: a text with three is rounded to the key
    // of another row.
    val of = merged(columns = """id: { silver: { type: "decimal(12,2)" } }""")
    drop(of, "f1.csv", "id,amount\n12.35,10\n12.50,20\n")
    ok(ran("run", of))
    ok(ran("run", of, "--layer", "silver"))
    val keys = keysFile("id\n12.50\n12.345\n").toString

    Seq(Seq("--dry-run"), Seq("--reason", "the request 2026-121")).foreach { how =>
      val refused = ran("erase", of, Seq("--keys-file", keys) ++ how: _*)
      withClue(s"${how.head}: ${refused.err}") {
        refused.exit shouldBe Main.Exit.Permanent
        refused.out shouldBe empty
        refused.err should (include(
          "the key of line 3 is not written exactly as a value of the column id " +
            "(decimal(12,2)), as Silver types it"
        ) and (include("Nothing was deleted") or include("deleted nothing")) and
          not include "12.345")
      }
    }

    // The row that the text would have been read as is where it was.
    val exact = keysFile("id\n12.35\n").toString
    ok(ran("erase", of, "--keys-file", exact, "--dry-run")).out should
      include(s"1 row from ${nameOf(of, "silver")}, 1 row from ${nameOf(of, "bronze")}")
  }

  test("erase of a file that is not one of keys is refused before anything is opened: 4") {
    val of = merged("id, country")
    def refused(keys: Path): String = {
      val ended = ran("erase", of, "--keys-file", keys.toString, "--reason", "the request 120")
      ended.exit shouldBe Main.Exit.Permanent
      ended.out shouldBe empty
      ended.errors.last shouldBe "Nothing was deleted."
      ended.err should not include Anna
      ended.errors.head
    }

    refused(files.lake.resolve("no-such-keys.csv")) shouldBe
      "error: --keys-file names a file that is not there"
    refused(keysFile(s"id\n$Anna\n")) should
      startWith("error: --keys-file names 1 column in its first line, which are not the columns")
    refused(keysFile(s"country,id\nes,$Anna\npt\n")) shouldBe
      "error: --keys-file line 3 has 1 value, and its first line names 2"
    // No run of any of them is recorded: nothing was opened.
    erasuresOf(of) shouldBe empty
  }
}

object EraseCommandSpec {
  private val Anna = "anna-7f3a9c"
  private val Bob = "bob-51e0d2"

  /** The one line of what a command said. */
  implicit private class Lines(private val lines: Seq[String]) extends AnyVal {
    def loneLine: String = {
      require(lines.size == 1, s"not one line: ${lines.mkString(" | ")}")
      lines.head
    }
  }
}
