package lakehouse.ingestion.it.cli

import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.{Main, Stop}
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

  /**
   * The operation of each commit of a table that adds a file or removes one, in their order, as
   * the files of its log say them. A commit that says something to the table, or that is of a
   * batch of no rows, has no file, and is none of what is compacted.
   */
  private def operationsOf(table: Path): Seq[String] =
    commitsOf(table).flatMap { commit =>
      val lines = Files.readAllLines(commit, UTF_8).asScala
      Option.when(
        lines.exists(line => line.startsWith("{\"add\":") || line.startsWith("{\"remove\":"))
      )(Operation.findFirstMatchIn(lines.head).map(_.group(1)).getOrElse(lines.head))
    }

  /** A command of a source of the deployment, and what it said that is no warning of a profile. */
  private def ran(command: String, of: Source, more: String*): Ran =
    ranWith(files.validProfile, command, of, more: _*)

  /** As `ran`, under a profile that a case writes for itself. */
  private def ranWith(profile: Path, command: String, of: Source, more: String*): Ran = {
    val ended = lakehouse.ingestion.it.support.ControlPlaneSchema
      .command(Map.empty)(Seq(command) ++ arguments(of, profile).tail ++ more: _*)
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
      "3 files \\(\\d+ bytes\\) written again as 1 file \\(\\d+ bytes\\), at version \\d+\\."
    operationsOf(bronze) shouldBe Seq.fill(3)("WRITE") :+ "OPTIMIZE"
    compactionsOf(of) shouldBe Seq(
      Seq(
        "bronze",
        "SUCCEEDED",
        s"bronze/${of.id.value.replace('.', '/')}",
        "true",
        "3",
        "1",
        // The version of its commit: the last of the table.
        (commitsOf(bronze).size - 1).toString
      )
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

  test(
    "while a compaction waits for the lease of the Silver of a source, every command that " +
      "takes that lease is skipped: 2, with nothing changed"
  ) {
    val of = intoBothLayers()
    (1 to 2).foreach { n =>
      drop(of, s"f$n.csv", s"id,name\n$n,a\n")
      ok(ran("run", of))
      ok(ran("run", of, "--layer", "silver"))
    }
    ok(ran("compact", of, "--layer", "silver"))
    val compaction = asSuperuser { c =>
      query(
        c,
        "SELECT run_id::text FROM control.ingestion_run WHERE source_id = ? AND run_kind = 'compact'",
        of.id.value
      ).head.head
    }
    // The mark of a compaction that waits for the lease, as its last attempt sets it
    // (ADR-0033 §1), on a lease that nobody holds.
    def awaited(by: Option[String]): Int = asSuperuser { c =>
      update(
        c,
        by.fold(
          "UPDATE control.source_lease SET waiting_run_id = NULL, waiting_epoch = NULL, " +
            "waiting_until = NULL, marked_at = NULL WHERE lease_key = ?"
        )(run =>
          s"UPDATE control.source_lease SET waiting_run_id = '$run', waiting_epoch = 1, " +
            "waiting_until = now() + interval '2 minutes', marked_at = now() " +
            "WHERE lease_key = ?"
        ),
        s"${of.id.value}/silver"
      )
    }
    def silverRuns: Seq[Seq[String]] = asSuperuser { c =>
      query(
        c,
        "SELECT run_kind, status FROM control.ingestion_run WHERE source_id = ? " +
          "AND layer = 'silver' AND run_kind <> 'compact' ORDER BY started_at, run_id",
        of.id.value
      )
    }
    val before = silverRuns
    val silver = operationsOf(tableOf(of, "silver"))
    drop(of, "f3.csv", "id,name\n3,a\n")
    ok(ran("run", of))
    awaited(Some(compaction)) shouldBe 1

    val waits = s"a compaction of silver/${of.id.value.replace('.', '/')}, the run " +
      s"$compaction, waits for the lease of"
    // The run of the source into Silver, which has a batch of Bronze to read, and the
    // reconciliation of its deletes: both are skipped, as under a lease that is held.
    Seq(ran("run", of, "--layer", "silver"), ran("reconcile-deletes", of)).foreach { skipped =>
      withClue(skipped.err)(skipped.exit shouldBe Main.Exit.SkippedLocked)
      skipped.err shouldBe empty
      skipped.lines.head should fullyMatch regex
        s"The run \\S+ of ${of.id.value} was skipped: $waits the source, until \\S+ at the " +
        "latest\\. Nothing was read or written\\."
    }
    // And the actions of an operator on that sequence (ADR-0021): recorded, with nothing changed.
    Seq(
      ran("reset-state", of, "--layer", "silver", "--reason", "the source changed"),
      ran("abandon-batch", of, "--layer", "silver", "--batch", "3", "--reason", "it is stuck")
    ).foreach { skipped =>
      withClue(skipped.err)(skipped.exit shouldBe Main.Exit.SkippedLocked)
      skipped.err shouldBe empty
      skipped.lines.head should fullyMatch regex
        s"The run \\S+ of ${of.id.value} was skipped: $waits the source in Silver until \\S+, " +
        "unless it is renewed\\. Nothing was changed; ask again once it has ended\\."
    }
    silverRuns.drop(before.size) shouldBe Seq(
      Seq("regular", "SKIPPED_LOCKED"),
      Seq("reconcile", "SKIPPED_LOCKED"),
      Seq("reset", "SKIPPED_LOCKED"),
      Seq("abandon", "SKIPPED_LOCKED")
    )
    operationsOf(tableOf(of, "silver")) shouldBe silver
    // The runs of the source into Bronze are not kept out: no lease of theirs is ever marked.
    drop(of, "f4.csv", "id,name\n4,a\n")
    ok(ran("run", of))

    // Once the mark is taken away, the source goes on into Silver with what it has.
    awaited(None) shouldBe 1
    ok(ran("run", of, "--layer", "silver")).out should include("2 rows read, 2 written")
  }

  test(
    "while a compaction holds the lease of the Silver of a source, every command that takes " +
      "that lease is skipped, and says that a compaction holds it, and of which table"
  ) {
    val of = intoBothLayers()
    (1 to 2).foreach { n =>
      drop(of, s"f$n.csv", s"id,name\n$n,a\n")
      ok(ran("run", of))
      ok(ran("run", of, "--layer", "silver"))
    }
    ok(ran("compact", of, "--layer", "silver"))
    val compaction = asSuperuser { c =>
      query(
        c,
        "SELECT run_id::text FROM control.ingestion_run WHERE source_id = ? AND run_kind = 'compact'",
        of.id.value
      ).head.head
    }
    // The lease as a compaction holds it for its last attempt, taken as the run that waited
    // for it (ADR-0033 §1), and as one that died with it leaves it until it runs out.
    def held(by: Option[String]): Int = asSuperuser { c =>
      update(
        c,
        by.fold(
          "UPDATE control.source_lease SET holder_run_id = NULL, instance_id = NULL, " +
            "acquired_at = NULL, expires_at = NULL, marked_at = NULL WHERE lease_key = ?"
        )(run =>
          s"UPDATE control.source_lease SET holder_run_id = '$run', instance_id = 'host:1:0', " +
            "epoch = epoch + 1, acquired_at = now(), marked_at = now(), " +
            "expires_at = now() + interval '2 minutes' WHERE lease_key = ?"
        ),
        s"${of.id.value}/silver"
      )
    }
    drop(of, "f3.csv", "id,name\n3,a\n")
    ok(ran("run", of))
    held(Some(compaction)) shouldBe 1

    val holds = s"a compaction of silver/${of.id.value.replace('.', '/')}, the run " +
      s"$compaction, holds the lease of"
    // The run of the source into Silver and the reconciliation of its deletes.
    Seq(ran("run", of, "--layer", "silver"), ran("reconcile-deletes", of)).foreach { skipped =>
      withClue(skipped.err)(skipped.exit shouldBe Main.Exit.SkippedLocked)
      skipped.err shouldBe empty
      skipped.lines.head should fullyMatch regex
        s"The run \\S+ of ${of.id.value} was skipped: $holds the source, until \\S+ at the " +
        "latest\\. Nothing was read or written\\."
    }
    // And the actions of an operator on that sequence (ADR-0021).
    Seq(
      ran("reset-state", of, "--layer", "silver", "--reason", "the source changed"),
      ran("abandon-batch", of, "--layer", "silver", "--batch", "3", "--reason", "it is stuck")
    ).foreach { skipped =>
      withClue(skipped.err)(skipped.exit shouldBe Main.Exit.SkippedLocked)
      skipped.err shouldBe empty
      skipped.lines.head should fullyMatch regex
        s"The run \\S+ of ${of.id.value} was skipped: $holds the source in Silver until \\S+, " +
        "unless it is renewed\\. Nothing was changed; ask again once it has ended\\."
    }

    // Once the lease is given up, the source goes on into Silver with what it has.
    held(None) shouldBe 1
    ok(ran("run", of, "--layer", "silver")).out should include("1 rows read, 1 written")
  }

  test(
    "compact --layer silver takes the lease of its source for its last attempt, for as long " +
      "as --lease-hold says, and gives it up"
  ) {
    val of = intoBothLayers()
    (1 to 2).foreach { n =>
      drop(of, s"f$n.csv", s"id,name\n$n,a\n")
      ok(ran("run", of))
      ok(ran("run", of, "--layer", "silver"))
    }
    // A deployment whose compactions have no attempt with no lease: each takes the leases of
    // its writers at once.
    val profile = files.profileFile(compaction = Some("{ attempts_without_lease: 0 }"))

    val compacted = ok(ranWith(profile, "compact", of, "--layer", "silver", "--lease-hold", "30m"))

    compacted.lines.head should include(
      s"compacted the table silver/${of.id.value.replace('.', '/')}"
    )
    asSuperuser { c =>
      query(
        c,
        "SELECT status, compacted ->> 'under_leases', compacted -> 'commit' ->> 'files_removed' " +
          "FROM control.ingestion_run WHERE source_id = ? AND run_kind = 'compact'",
        of.id.value
      )
    } shouldBe Seq(Seq("SUCCEEDED", "true", "2"))
    // The lease of the source into Silver was taken by its two runs and by the compaction,
    // and is free: nothing holds it, and nothing waits for it.
    asSuperuser { c =>
      query(
        c,
        "SELECT epoch::text, holder_run_id IS NULL, waiting_run_id IS NULL " +
          "FROM control.source_lease WHERE lease_key = ?",
        s"${of.id.value}/silver"
      )
    } shouldBe Seq(Seq("3", "t", "t"))
    drop(of, "f3.csv", "id,name\n3,a\n")
    ok(ran("run", of))
    ok(ran("run", of, "--layer", "silver")).out should include("1 rows read, 1 written")
  }

  test(
    "compact that a signal comes to while it waits for the lease of its source ends in 128 + " +
      "the signal, with its mark taken away and nothing compacted"
  ) {
    val of = intoBothLayers()
    (1 to 2).foreach { n =>
      drop(of, s"f$n.csv", s"id,name\n$n,a\n")
      ok(ran("run", of))
      ok(ran("run", of, "--layer", "silver"))
    }
    val profile = files.profileFile(compaction = Some("{ attempts_without_lease: 0 }"))
    val key = s"${of.id.value}/silver"
    // A run of the source into Silver holds its lease, in the middle of its batch: the row of
    // the lease, taken again by its last run.
    val holder = asSuperuser { c =>
      query(
        c,
        "SELECT run_id::text FROM control.ingestion_run WHERE source_id = ? AND layer = 'silver' " +
          "ORDER BY started_at DESC, run_id DESC LIMIT 1",
        of.id.value
      ).head.head
    }
    asSuperuser { c =>
      update(
        c,
        s"UPDATE control.source_lease SET holder_run_id = '$holder', instance_id = 'host:1:0', " +
          "epoch = epoch + 1, acquired_at = now(), expires_at = now() + interval '5 minutes' " +
          "WHERE lease_key = ?",
        key
      ) shouldBe 1
    }
    def lease: Seq[String] = asSuperuser { c =>
      query(
        c,
        "SELECT holder_run_id::text, (waiting_run_id IS NOT NULL)::text " +
          "FROM control.source_lease WHERE lease_key = ?",
        key
      ).head
    }
    val silver = operationsOf(tableOf(of, "silver"))

    // The command, with a signal that the test sends once the compaction waits.
    val signal = new AtomicReference(Option.empty[Int])
    val stop = new Stop { override def requested: Option[Int] = signal.get }
    val (out, err) = (new ByteArrayOutputStream, new ByteArrayOutputStream)
    val running = Future {
      Main.run(
        Seq("compact") ++ arguments(of, profile).tail ++ Seq("--layer", "silver"),
        new PrintStream(out, true, "UTF-8"),
        new PrintStream(err, true, "UTF-8"),
        Map.empty[String, String].get,
        stop
      )
    }(ExecutionContext.global)
    val deadline = System.nanoTime() + 2.minutes.toNanos
    while (lease != Seq(holder, "true") && System.nanoTime() < deadline) Thread.sleep(50)
    lease shouldBe Seq(holder, "true")
    running.isCompleted shouldBe false

    signal.set(Some(15))

    // 143, as a SIGTERM that came before it started: it had compacted nothing, and now holds
    // nothing of its source.
    Await.result(running, 1.minute) shouldBe 128 + 15
    val said = err.toString("UTF-8").linesIterator.filterNot(_.startsWith("warning: ")).toSeq
    said.head should fullyMatch regex
      "error: SIGTERM came while the compaction waited: the run \\S+ was asked to stop while " +
      s"it waited for the leases of the sources that write silver/\\S+ \\(${of.id.value}/silver\\), " +
      "and stopped: it gave up the leases that it held, and took its marks away\\. Nothing was " +
      "compacted: a compaction that is asked for again tries again\\."
    out.toString("UTF-8") shouldBe empty
    // The run in flight still holds its lease, and nothing waits for it any more.
    lease shouldBe Seq(holder, "false")
    operationsOf(tableOf(of, "silver")) shouldBe silver
    asSuperuser { c =>
      query(
        c,
        "SELECT status, error_class, compacted ->> 'under_leases', " +
          "compacted ->> 'waited_for_leases' FROM control.ingestion_run " +
          "WHERE source_id = ? AND run_kind = 'compact'",
        of.id.value
      )
      // It waited for the leases, and did not come to hold them (P11.10 c).
    } shouldBe Seq(Seq("FAILED", "transient", "false", "true"))

    // Once that run has given its lease up, the same command compacts.
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET holder_run_id = NULL, instance_id = NULL, " +
          "acquired_at = NULL, expires_at = NULL WHERE lease_key = ?",
        key
      ) shouldBe 1
    }
    ok(ranWith(profile, "compact", of, "--layer", "silver")).lines.head should include(
      "written again as 1 file"
    )
  }

  test("a signal before the compaction ends in 128 + the signal, with nothing compacted") {
    // Discovery §14.1, with no test of its own until the review of P11.10: the signal comes
    // before the command has done anything, and no run is recorded.
    val of = intoBothLayers()
    drop(of, "f1.csv", "id,name\n1,a\n")
    ok(ran("run", of))
    val (out, err) = (new ByteArrayOutputStream, new ByteArrayOutputStream)

    val exit = Main.run(
      Seq("compact") ++ arguments(of, files.validProfile).tail,
      new PrintStream(out, true, "UTF-8"),
      new PrintStream(err, true, "UTF-8"),
      Map.empty[String, String].get,
      new Stop { override def requested: Option[Int] = Some(15) }
    )

    exit shouldBe 143
    out.toString("UTF-8") shouldBe empty
    err.toString("UTF-8").linesIterator.filterNot(_.startsWith("warning: ")).toSeq shouldBe
      Seq("error: SIGTERM came before the compaction. Nothing was compacted.")
    compactionsOf(of) shouldBe empty
    operationsOf(tableOf(of, "bronze")) shouldBe Seq("WRITE")
  }
}

object CompactCommandSpec {

  /** The operation of a commit, in the line that says what the commit is. */
  private val Operation = """"operation":"([^"]*)"""".r

  /** What the records that a test has set apart hold, and no log of a table may. */
  private val Held = "PERSON-KAPPA"
}
