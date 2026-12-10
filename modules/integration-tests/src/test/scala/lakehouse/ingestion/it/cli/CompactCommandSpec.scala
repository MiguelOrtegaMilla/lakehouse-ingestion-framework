package lakehouse.ingestion.it.cli

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.DeploymentFiles
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `compact` as it is deployed (ADR-0031 §1, ADR-0033 §5; discovery §17, P11.8):
 * the files of the table of a source put together, in Bronze, in Silver and in its quarantine,
 * beside the commands that write them, with what it says and the code that it ends in.
 *
 * The commands are in this JVM, through `Main.run`, each with the session that it opens for
 * itself, which is that of a run: what they left is read from the logs of their tables on disk,
 * and from the control plane. What a compaction does beside a write that meets it is in
 * `CompactionSpec`.
 */
final class CompactCommandSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with ControlPlaneSuite {

  import CompactCommandSpec._

  private lazy val files = new DeploymentFiles(pg, Files.createTempDirectory("compact-command-"))
  import files.{arguments, drop}

  override def afterAll(): Unit =
    try files.close()
    finally super.afterAll()

  /** A source of CSV files into Bronze and Silver, each row of a key of its own. */
  private def intoBothLayers(): Source = {
    val id = newSourceId()
    Files.createDirectories(files.directoryOf(id))
    val text =
      s"""id: $id
         |connector: { type: file, path: ${files.directoryOf(id).getFileName}, format: csv }
         |load: { mode: new_files }
         |keys: [id]
         |targets:
         |  bronze: { table: bronze/${id.value.replace('.', '/')} }
         |  silver: { table: silver/${id.value.replace('.', '/')} }
         |""".stripMargin
    Files.write(files.sources.resolve(s"$id.yaml"), text.getBytes(UTF_8))
    Source.load(s"$id.yaml", text).value.value
  }

  private def tableOf(of: Source, layer: String): Path =
    files.lake.resolve(s"$layer/${of.id.value.replace('.', '/')}")

  private def quarantineOf(of: Source): Path =
    files.lake.resolve(s"_quarantine/bronze/${of.id.value}")

  /** The files of the log of a table that are its commits, in their order. */
  private def commitsOf(table: Path): Seq[Path] =
    Using.resource(Files.list(table.resolve("_delta_log")))(
      _.iterator.asScala.filter(_.getFileName.toString.endsWith(".json")).toVector.sorted
    )

  /** The operation of each commit of a table, in their order, as the files of its log say them. */
  private def operationsOf(table: Path): Seq[String] =
    commitsOf(table).map { commit =>
      val info = Files.readAllLines(commit, UTF_8).asScala.head
      Operation.findFirstMatchIn(info).map(_.group(1)).getOrElse(info)
    }

  /** A command of a source of the deployment, and what it said that is no warning of a profile. */
  private def ran(command: String, of: Source, more: String*): Ran = {
    val ended = lakehouse.ingestion.it.support.ControlPlaneSchema
      .command(Map.empty)(Seq(command) ++ arguments(of).tail ++ more: _*)
    ended.copy(err = ended.errors.filterNot(_.startsWith("warning: ")).map(_ + "\n").mkString)
  }

  private def ok(ended: Ran): Ran = {
    withClue(ended.err)(ended.exit shouldBe Main.Exit.Ok)
    ended.err shouldBe empty
    ended
  }

  /** The compactions that the control plane has of a source, the first first, as it says them. */
  private def compactionsOf(of: Source): Seq[Seq[String]] = asSuperuser { c =>
    query(
      c,
      """SELECT layer, status, compaction_table, coalesce(compacted ->> 'whole', 'none'),
        |       coalesce(compacted -> 'commit' ->> 'files_removed', 'none'),
        |       coalesce(compacted -> 'commit' ->> 'files_added', 'none'),
        |       coalesce(compacted -> 'commit' ->> 'version', 'none')
        |  FROM control.ingestion_run
        | WHERE source_id = ? AND run_kind = 'compact' ORDER BY started_at, run_id""".stripMargin,
      of.id.value
    )
  }

  test(
    "compact puts the files of a table of Bronze together beside the runs of its source, " +
      "and those of Silver, each in one commit"
  ) {
    val of = intoBothLayers()
    val (bronze, silver) = (tableOf(of, "bronze"), tableOf(of, "silver"))
    (1 to 2).foreach { n =>
      drop(of, s"f$n.csv", s"id,name\n$n,a\n")
      ok(ran("run", of))
      ok(ran("run", of, "--layer", "silver"))
    }
    drop(of, "f3.csv", "id,name\n3,a\n")
    ok(ran("run", of))
    operationsOf(bronze) shouldBe Seq.fill(3)("WRITE")

    // Bronze unless said, as every command of a layer.
    val compacted = ok(ran("compact", of))

    compacted.lines should have size 1
    compacted.lines.head should fullyMatch regex
      s"The run \\S+ compacted the table bronze/${of.id.value.replace('.', '/')}, at file:\\S+: " +
      "3 files \\(\\d+ bytes\\) written again as 1 file \\(\\d+ bytes\\), at version 3\\."
    operationsOf(bronze) shouldBe Seq.fill(3)("WRITE") :+ "OPTIMIZE"
    compactionsOf(of) shouldBe Seq(
      Seq("bronze", "SUCCEEDED", s"bronze/${of.id.value.replace('.', '/')}", "true", "3", "1", "3")
    )

    // The run of the source into Silver reads its range of Bronze, the last batch and the
    // compaction after it, and takes the one row that is new: no row of a file that was
    // written again is read twice, and its counts agree (ADR-0032).
    val merged = ok(ran("run", of, "--layer", "silver"))
    merged.out should include("1 rows read, 1 written")
    operationsOf(silver).count(_ == "MERGE") should be >= 2

    // Asked again, it finds nothing to put together, and commits nothing.
    val again = ok(ran("compact", of, "--layer", "bronze"))
    again.lines.head should include("found nothing to put together in the table bronze/")
    operationsOf(bronze) shouldBe Seq.fill(3)("WRITE") :+ "OPTIMIZE"

    // And the table of Silver, which each batch of new keys left a file more in.
    val before = operationsOf(silver)
    val ofSilver = ok(ran("compact", of, "--layer", "silver"))
    ofSilver.lines.head should include(
      s"compacted the table silver/${of.id.value.replace('.', '/')}"
    )
    ofSilver.lines.head should include("written again as 1 file")
    operationsOf(silver) shouldBe before :+ "OPTIMIZE"
    compactionsOf(of).map(run => (run(0), run(1), run(4))) shouldBe Seq(
      ("bronze", "SUCCEEDED", "3"),
      ("bronze", "SUCCEEDED", "none"),
      ("silver", "SUCCEEDED", "3")
    )
    // The runs of the source go on as before, into both.
    drop(of, "f4.csv", "id,name\n4,a\n")
    ok(ran("run", of))
    ok(ran("run", of, "--layer", "silver")).out should include("1 rows read, 1 written")
  }

  test("compact --quarantine puts the quarantine of a source together, and leaves its table") {
    val of = files.fileSource(newSourceId(), rejected = Some("0.9"))
    val (bronze, quarantine) = (tableOf(of, "bronze"), quarantineOf(of))
    (1 to 3).foreach { n =>
      drop(of, s"f$n.csv", s"id,name\n$n,a\n9$n,$Held,one value too many\n")
      ok(ran("run", of))
    }
    (operationsOf(bronze), operationsOf(quarantine)) shouldBe
      ((Seq.fill(3)("WRITE"), Seq.fill(3)("WRITE")))
    val before = ok(ran("quarantine", of)).out
    before should include("3 records")

    val compacted = ok(ran("compact", of, "--quarantine"))

    compacted.lines.head should include(
      s"compacted the table _quarantine/bronze/${of.id.value}, at file:"
    )
    compacted.lines.head should include("3 files")
    // ADR-0033 §5: the quarantine, and not the table of the source, which is as it was.
    (operationsOf(bronze), operationsOf(quarantine)) shouldBe
      ((Seq.fill(3)("WRITE"), Seq.fill(3)("WRITE") :+ "OPTIMIZE"))
    compactionsOf(of) shouldBe Seq(
      Seq("bronze", "SUCCEEDED", s"_quarantine/bronze/${of.id.value}", "true", "3", "1", "3")
    )
    // What it shows is what it showed: every record, under the run that set it apart.
    ok(ran("quarantine", of)).out shouldBe before
    // And the commit of the compaction has no text of a record: the file that it wrote keeps
    // statistics of the columns that a quarantine says, and of no other.
    val commit = new String(Files.readAllBytes(commitsOf(quarantine).last), UTF_8)
    commit should include("minValues")
    commit should not include Held
    commit should not include "raw_record"

    // A source that is disabled is a pause that somebody chose: no run of it writes its table,
    // and the table is compacted all the same.
    val file = files.sources.resolve(s"${of.id}.yaml")
    Files.write(
      file,
      (new String(Files.readAllBytes(file), UTF_8) + "enabled: false\n").getBytes(UTF_8)
    )
    ok(ran("run", of)).out should include("is disabled (enabled: false), and was not run")
    ok(ran("compact", of)).lines.head should include("compacted the table bronze/")
    operationsOf(bronze) shouldBe Seq.fill(3)("WRITE") :+ "OPTIMIZE"
  }

  test("a compaction of a table that another compaction holds the lease of is skipped: 2") {
    val of = files.fileSource(newSourceId())
    val bronze = tableOf(of, "bronze")
    (1 to 2).foreach { n =>
      drop(of, s"f$n.csv", s"id,name\n$n,a\n")
      ok(ran("run", of))
    }
    // A table that is not there has nothing to compact, and no lease is left held by it.
    ok(ran("compact", of, "--quarantine")).lines.head should include("found no table at")
    ok(ran("compact", of))
    val holder = asSuperuser { c =>
      query(
        c,
        "SELECT run_id::text FROM control.ingestion_run WHERE source_id = ? " +
          "AND run_kind = 'compact' AND compacted IS NOT NULL",
        of.id.value
      ).head.head
    }
    // Another compaction of the table holds its lease: the row of the lease, taken again.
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
        s"compaction:%/bronze/${of.id.value.replace('.', '/')}"
      )
    }
    held(Some(holder)) shouldBe 1
    drop(of, "f3.csv", "id,name\n3,a\n")
    // The runs of the source are not kept out by it: the lease of their sequence is another.
    ok(ran("run", of))

    val skipped = ran("compact", of)

    skipped.exit shouldBe Main.Exit.SkippedLocked
    skipped.err shouldBe empty
    skipped.lines.head should fullyMatch regex
      s"The run \\S+ of ${of.id.value} was skipped: the run $holder holds the lease of the " +
      s"compaction of bronze/${of.id.value.replace('.', '/')} until \\S+, unless it is renewed\\. " +
      "One compaction of a table runs at a time, whichever of its sources asked for it\\. " +
      "Nothing was compacted\\."
    operationsOf(bronze).count(_ == "OPTIMIZE") shouldBe 1
    compactionsOf(of).map(run => run(1) -> run(2)).last shouldBe
      ("SKIPPED_LOCKED" -> s"bronze/${of.id.value.replace('.', '/')}")

    // Once it is given up, the table is compacted: what the run in between wrote, and the rest.
    held(None) shouldBe 1
    ok(ran("compact", of)).lines.head should include("2 files")
  }
}

object CompactCommandSpec {

  /** The operation of a commit, in the line that says what the commit is. */
  private val Operation = """"operation":"([^"]*)"""".r

  /** What the records that a test has set apart hold, and no log of a table may. */
  private val Held = "PERSON-KAPPA"
}
