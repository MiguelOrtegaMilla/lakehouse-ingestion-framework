package lakehouse.ingestion.it.erasure

import java.nio.file.Files
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.time.temporal.ChronoUnit

import scala.collection.mutable.ArrayBuffer

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{ErasurePoint, ExpiryPoint, FaultHooks, FaultPoint}
import lakehouse.ingestion.engine.expiry.Expirations
import lakehouse.ingestion.it.control.ReadsTheViews
import lakehouse.ingestion.it.support.Died
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore, SimulatedCrash}
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the views of the control plane say of what was deleted from a table, on real runs, read
 * by the role that reads them and nothing else (discovery §13.5, §17, P12.4; ADR-0035): the
 * erasure of the rows of a person, the expiry of the records of a quarantine, and the vacuums
 * after them, by which what they deleted is in the files and in the log of the table no longer.
 *
 * What they say while a run deletes is read at a point of it, on its own thread: nothing of the
 * run goes on meanwhile.
 */
final class DeletionViewsSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with ErasureSuite
    with ReadsTheViews {

  /** A source with a row of each of two people, in Bronze and in Silver. */
  private def twoPeople(): Source = {
    val ours = orders()
    toBronze(ours, "a1.csv", s"id,amount\n$Anna,10\n$Bob,20\n")
    ingested(toSilver(ours))
    assertSilverLedger(ours)
    assertLedger(ours)
    ours
  }

  /**
   * What the view of deletions says of each table that a run looked at, by the name of the
   * table: what is known of what it deleted and how many rows; how many keys it was given; the
   * run that found its commits; and the vacuums by which its files and its log are gone.
   */
  private def said(run: RunId): Seq[Seq[String]] = read(
    "SELECT table_path, run_kind, status, deleted, coalesce(rows_deleted::text, '-'), " +
      "coalesce(keys::text, '-'), coalesce(found_by_run::text, '-'), " +
      "coalesce(files_vacuumed_by::text, '-'), coalesce(log_cleaned_by::text, '-') " +
      "FROM observability.deletions WHERE run_id = ? ORDER BY table_path",
    run.uuid
  )

  /** What the view of runs says of a run that deletes. */
  private def inRuns(run: RunId): Seq[String] = read(
    "SELECT run_kind, status, coalesce(erasure_keys::text, '-'), " +
      "coalesce(expire_table, '-'), coalesce(rows_deleted::text, '-') " +
      "FROM observability.runs WHERE run_id = ?",
    run.uuid
  ).loneElement

  test(
    "an erasure is one run in flight while it deletes, which keeps the sequences of its " +
      "source out, and each of its tables says what it deleted, until when it is kept, and " +
      "the vacuums that it is gone by"
  ) {
    val ours = twoPeople()
    val (ofBronze, ofSilver) =
      (ours.targets.bronze.table.value, ours.targets.silver.value.table.value)
    val seen = ArrayBuffer.empty[(Seq[Seq[String]], Seq[Seq[String]])]

    val done = erased(
      erase(
        ours,
        Seq(Anna),
        erasingAt(ErasurePoint.BeforeItsDeletes) { _ =>
          seen += read(
            "SELECT run_id::text, layer, run_kind FROM observability.runs_in_flight " +
              "WHERE source_id = ?",
            ours.id.value
          ) -> read(
            "SELECT lease_key, layer, phase, coalesce(compaction_run::text, '-'), " +
              "coalesce(compaction_table, '-'), paused_by_run::text, paused_by_kind, " +
              "paused_by_source FROM observability.paused_sources WHERE source_id = ? " +
              "ORDER BY lease_key",
            ours.id.value
          )
        }
      )
    )

    val run = done.run.toString
    val (inFlight, paused) = seen.loneElement
    // One run, by the lease of its source, though it holds that of Silver and of its tables.
    inFlight shouldBe Seq(Seq(run, "bronze", "erase"))
    // And both sequences of the source are kept out by it, which is no compaction.
    paused shouldBe Seq(Layer.Bronze, Layer.Silver).map { layer =>
      Seq(
        LeaseKey.of(ours.id, layer).value,
        layer.name,
        "holding",
        "-",
        "-",
        run,
        "erase",
        ours.id.value
      )
    }
    read("SELECT 1 FROM observability.paused_sources WHERE source_id = ?", ours.id.value) shouldBe
      empty

    // Each table, with what the run deleted there: no vacuum of either has come yet.
    said(done.run) shouldBe Seq(
      Seq(ofBronze, "erase", "SUCCEEDED", "yes", "1", "1", "-", "-", "-"),
      Seq(ofSilver, "erase", "SUCCEEDED", "yes", "1", "1", "-", "-", "-")
    )
    inRuns(done.run) shouldBe Seq("erase", "SUCCEEDED", "1", "-", "2")
    // Who asked and why, and until when each table keeps what was deleted: its files for a
    // week after the commit, and its log for thirty days and one more.
    read(
      "SELECT requested_by, reason, (keeps_files = interval '7 days')::text, " +
        "(keeps_log = interval '30 days')::text, " +
        "(files_kept_until = deleted_at + interval '7 days')::text, " +
        "(log_kept_until = deleted_at + interval '31 days')::text, deletion_vectors::text " +
        "FROM observability.deletions WHERE run_id = ?",
      done.run.uuid
    ).distinct.loneElement shouldBe
      Seq("dpo", "the request 2026-118 of a customer", "true", "true", "true", "true", "false")

    // The table of Bronze keeps a file for seconds now, and a vacuum of it comes after them,
    // by the clock of its process and by that of the control plane, which its horizon is of.
    val table = bronze(ours)
    keeps(table)
    eventually("a VACUUM of Bronze would delete what the erasure left")(wouldDelete(table) >= 1)
    eventually("the horizon of a vacuum is after the commit of the erasure") {
      read(
        s"SELECT (now() - interval '${Keeps.toSeconds} seconds' > deleted_at)::text " +
          "FROM observability.deletions WHERE run_id = ? AND table_path = ?",
        done.run.uuid,
        ofBronze
      ).loneElement.loneElement == "true"
    }
    val first = vacuumed(vacuum(ours, Layer.Bronze))

    said(done.run).map(_.takeRight(2)) shouldBe Seq(Seq(first.run.toString, "-"), Seq("-", "-"))

    // The table keeps its log for a day, and what it has up to the checkpoint of that vacuum
    // is of forty days ago: the next vacuum writes a checkpoint, and Delta takes the commits
    // before, with that of the erasure, out of the log.
    val checkpoint = first.vacuum.value.log.value.checkpoint
    spark
      .sql(
        s"ALTER TABLE delta.`${table.uri}` SET TBLPROPERTIES " +
          "('delta.logRetentionDuration' = 'interval 1 days', " +
          // Said again with it: Delta holds the one to the other by what one statement says.
          s"'delta.deletedFileRetentionDuration' = 'interval ${Keeps.toSeconds} seconds')"
      )
      .collect()
    val fortyDaysAgo = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    (0L to checkpoint).foreach { version =>
      Files.setLastModifiedTime(
        directoryOf(table).resolve("_delta_log").resolve(f"$version%020d.json"),
        fortyDaysAgo
      )
    }
    DeltaLog.clearCache()
    val second = vacuumed(vacuum(ours, Layer.Bronze))

    val left = second.vacuum.value.log.value
    left.firstCommit shouldBe checkpoint
    said(done.run).map(_.takeRight(2)) shouldBe
      Seq(Seq(first.run.toString, second.run.toString), Seq("-", "-"))
    // And each vacuum says what it left of the log.
    read(
      "SELECT log_checkpoint::text, log_first_commit::text, log_temps_removed::text, " +
        "log_temps_kept::text FROM observability.vacuums WHERE run_id = ?",
      second.run.uuid
    ).loneElement shouldBe
      Seq(left.checkpoint, left.firstCommit, left.tempsRemoved, left.tempsKept).map(_.toString)
  }

  /**
   * What the view of deletions says of how far the deletion of a run from a table got: what is
   * known of it, the run after it that left no row of it behind a vector, the command that
   * ends it, and whether it says by when its files are gone.
   */
  private def ended(run: RunId, table: String): Seq[String] = read(
    "SELECT deleted, coalesce(finished_by_run::text, '-'), coalesce(to_finish, '-'), " +
      "(files_kept_until IS NOT NULL)::text " +
      "FROM observability.deletions WHERE run_id = ? AND table_path = ?",
    run.uuid,
    table
  ).loneElement

  test(
    "what an erasure that died between its delete and its purge left, in a table whose " +
      "vectors hide rows, is a deletion whose purge is pending, with the command that ends " +
      "it, until a run after it says that it wrote the files again"
  ) {
    val ours = twoPeople()
    val table = bronze(ours)
    val ofBronze = ours.targets.bronze.table.value
    spark.sql(
      s"ALTER TABLE delta.`${table.uri}` SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    ): Unit
    val before = versionAt(table)

    // Inside the commit of its purge, the second that it makes to Bronze: its delete is
    // there, and the row of the person is in a file of the table still, behind a vector.
    val ofItsPurge = f"${before + 2}%020d"
    HookedLogStore.crashAt(LogPoint.BeforeInsert) { file =>
      inTheLogOf(table.uri)(file) && file.getName.startsWith(ofItsPurge)
    }
    try intercept[SimulatedCrash](erase(ours, Seq(Anna))): Unit
    finally HookedLogStore.disarm()
    val dead = deadErasureOf(ours)
    commitsOf(table).last._2 shouldBe "MERGE"
    val again =
      s"erase --source ${ours.id} --keys-file <the keys of the run $dead> --reason <text>"
    // Nobody has looked for its commits: what it deleted is not known. It is a run that is
    // running, for all that its row says, until another takes a lease that it held: its
    // source, here, with a batch more. From then on the command that ends it is said.
    ended(dead, ofBronze) shouldBe Seq("unknown", "-", "-", "false")
    toBronze(ours, "a2.csv", s"id,amount\n$Carl,30\n", later)
    ingested(toSilver(ours))
    runOf(dead).status shouldBe RunStatus.Abandoned
    ended(dead, ofBronze) shouldBe Seq("unknown", "-", again, "false")

    // The next erasure finds its delete, and writes the files again. Until it says so, with
    // its end, the deletion of the one that died is one whose purge is pending.
    val meanwhile = ArrayBuffer.empty[Seq[String]]
    val done = erased(
      erase(
        ours,
        Seq(Anna),
        erasingAt(ErasurePoint.AfterBronze)(_ => meanwhile += ended(dead, ofBronze))
      )
    )

    meanwhile.loneElement shouldBe Seq("purge pending", "-", again, "false")
    commitsOf(table).last._2 shouldBe "REORG"
    // And then it is deleted, by the run that ended it: its files are kept from the purge of
    // that run on, and not from its own delete.
    ended(dead, ofBronze) shouldBe Seq("yes", done.run.toString, "-", "true")
    read(
      "SELECT (d.files_kept_until = n.purged_at + n.keeps_files)::text, " +
        "(d.files_kept_until > d.deleted_at + d.keeps_files)::text " +
        "FROM observability.deletions d, observability.deletions n " +
        "WHERE d.run_id = ? AND d.table_path = ? AND n.run_id = ? AND n.table_path = ?",
      dead.uuid,
      ofBronze,
      done.run.uuid,
      ofBronze
    ).loneElement shouldBe Seq("true", "true")
    // The run that ended it deleted nothing there itself, and says its purge.
    ended(done.run, ofBronze) shouldBe Seq("no", "-", "-", "true")
  }

  test(
    "what an erasure that died deleted is not known until the next one looks for its " +
      "commits, and then it is what they say"
  ) {
    val ours = twoPeople()
    val ofSilver = ours.targets.silver.value.table.value

    intercept[Died](
      erase(ours, Seq(Anna), erasingAt(ErasurePoint.AfterSilver)(_ => throw new Died))
    )

    val dead = holderOf(ours).value
    said(dead) shouldBe Seq(Seq(ofSilver, "erase", "RUNNING", "unknown", "-", "1", "-", "-", "-"))
    inRuns(dead) shouldBe Seq("erase", "RUNNING", "1", "-", "-")
    // Its leases run out, every one.
    (Seq(silver(ours), bronze(ours), silverQuarantine(ours)).map(leaseOf) ++
      Seq(LeaseKey.of(ours.id, Layer.Bronze), silverKey(ours))).foreach(runsOut)

    val done = erased(erase(ours, Seq(Anna)))

    said(dead) shouldBe
      Seq(Seq(ofSilver, "erase", "ABANDONED", "yes", "1", "1", done.run.toString, "-", "-"))
    inRuns(dead) shouldBe Seq("erase", "ABANDONED", "1", "-", "1")
    // The one that found it had nothing left to delete there, and deleted from Bronze.
    said(done.run).map(_.slice(3, 5)) shouldBe Seq(Seq("yes", "1"), Seq("no", "-"))
    inRuns(done.run) shouldBe Seq("erase", "SUCCEEDED", "1", "-", "1")
  }

  test(
    "an expiry is one run in flight while it runs, with its quarantine, and then one that " +
      "deleted from it the records that were rejected before a moment"
  ) {
    val ours = fileSource(rejected = Some("0.9"))
    toBronze(ours, "f1.csv", "id,name\n1,a\n91,b,one value too many\n")
    val name = quarantineTable(ours).value
    val seen = ArrayBuffer.empty[Seq[Seq[String]]]
    val hooks = new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def expiring(point: ExpiryPoint, run: RunStart): Unit =
        if (point == ExpiryPoint.WithItsLease)
          seen += read(
            "SELECT run_id::text, layer, run_kind, expire_table " +
              "FROM observability.runs_in_flight WHERE source_id = ?",
            ours.id.value
          )
    }

    val done = new Expirations(database, spark, lakeRoot, timing, retries, hooks)
      .expire(ours, versionOf(ours), Layer.Bronze) match {
      case done: Expirations.Outcome.Done => done
      case other => fail(s"nothing expired: $other")
    }

    seen.loneElement shouldBe Seq(Seq(done.run.toString, "bronze", "expire", name))
    said(done.run) shouldBe
      Seq(Seq(name, "expire", "SUCCEEDED", "yes", "1", "-", "-", "-", "-"))
    inRuns(done.run) shouldBe Seq("expire", "SUCCEEDED", "-", name, "1")
    // It says the moment that it deleted the records before, and no key: it is given none.
    read(
      "SELECT (rejected_before < now() - interval '6 days')::text, " +
        "coalesce(requested_by, '-'), (files_kept_until = deleted_at + keeps_files)::text " +
        "FROM observability.deletions WHERE run_id = ?",
      done.run.uuid
    ).loneElement shouldBe Seq("true", "-", "true")
  }
}
