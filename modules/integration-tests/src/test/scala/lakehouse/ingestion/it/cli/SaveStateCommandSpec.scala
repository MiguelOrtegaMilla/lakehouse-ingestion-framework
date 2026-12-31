package lakehouse.ingestion.it.cli

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.{Main, RunSession}
import lakehouse.ingestion.core.config.{ConfigLoader, Source}
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.DeploymentFiles
import org.apache.spark.sql.SparkSession
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `save-state` from end to end (ADR-0037 §2), as a person or whatever starts the
 * runs gives it: the files of a deployment, a real PostgreSQL, real Delta tables on the
 * coordinated LogStore, and each command through `Main.run`. In its two ways: the sequences of
 * one source, and those of the control plane that are due, which is what is started day by day.
 *
 * What a state is saved from, and what is said where it cannot be saved, is that of the vacuum,
 * by the same code (`StatesSavedByAVacuumSpec`).
 *
 * A sequence is made due by the time of its last batch, written back in the control plane as
 * the superuser: no test waits half the time that a table keeps its log for.
 */
final class SaveStateCommandSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with ControlPlaneSuite {

  private lazy val files = new DeploymentFiles(pg, Files.createTempDirectory("save-state-"))
  import files.{arguments, drop}

  override def afterAll(): Unit =
    try files.close()
    finally super.afterAll()

  private def tableOf(of: Source, layer: String = "bronze"): Path =
    files.lake.resolve(s"$layer/${of.id.value.replace('.', '/')}")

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

  private val Operation = "\"operation\":\"([^\"]+)\"".r

  /** A command of a source of the deployment, and what it said that is no warning of a profile. */
  private def ran(command: String, of: Source, more: String*): Ran = withoutWarnings(
    lakehouse.ingestion.it.support.ControlPlaneSchema
      .command(Map.empty)(Seq(command) ++ arguments(of).tail ++ more: _*)
  )

  /** `save-state` of the deployment, with `more`: the sequences of a source, or those due. */
  private def save(more: String*): Ran = withoutWarnings(
    lakehouse.ingestion.it.support.ControlPlaneSchema.command(Map.empty)(
      Seq(
        "save-state",
        "--profile",
        files.validProfile.toString,
        "--sources",
        files.sources.toString
      ) ++ more: _*
    )
  )

  private def withoutWarnings(ended: Ran): Ran =
    ended.copy(err = ended.errors.filterNot(_.startsWith("warning: ")).map(_ + "\n").mkString)

  private def ok(ended: Ran): Ran = {
    withClue(ended.err)(ended.exit shouldBe Main.Exit.Ok)
    ended.err shouldBe empty
    ended
  }

  /** A source of files with `batches` in its table of Bronze. */
  private def inBronze(batches: Int = 1): Source = {
    val of = files.fileSource(newSourceId())
    (1 to batches).foreach { n =>
      drop(of, s"f$n.csv", s"id,name\n$n,a\n")
      ok(ran("run", of))
    }
    of
  }

  /**
   * The last batch of a sequence was committed so long ago, by what the control plane has of
   * it: `ago`, as PostgreSQL reads an interval.
   */
  private def committed(sequence: String, ago: String): Unit = asSuperuser { c =>
    update(
      c,
      "ALTER TABLE control.ingestion_batch DISABLE TRIGGER ingestion_batch_ended_stays"
    ): Unit
    try
      update(
        c,
        s"""UPDATE control.ingestion_batch SET committed_at = now() - interval '$ago'
           | WHERE txn_app_id = ? AND batch_seq =
           |       (SELECT max(batch_seq) FROM control.ingestion_batch WHERE txn_app_id = ?)""".stripMargin,
        sequence,
        sequence
      ) shouldBe 1
    finally
      update(
        c,
        "ALTER TABLE control.ingestion_batch ENABLE TRIGGER ingestion_batch_ended_stays"
      ): Unit
  }: Unit

  /** What the control plane has that the looks at a sequence found, in their order. */
  private def foundOf(sequence: String): Seq[(String, String, String)] = asSuperuser { c =>
    query(
      c,
      "SELECT batch_seq::text, outcome, coalesce(taken_from, '-') FROM control.saved_state " +
        "WHERE txn_app_id = ? ORDER BY saved_state_id",
      sequence
    ).map(row => (row.head, row(1), row(2)))
  }

  /** The runs that saved the states of a source, the first first: their sequence and status. */
  private def savesOf(of: Source): Seq[(String, String)] = asSuperuser { c =>
    query(
      c,
      "SELECT txn_app_id, status FROM control.ingestion_run WHERE source_id = ? " +
        "AND run_kind = 'save' ORDER BY started_at, run_id",
      of.id.value
    ).map(row => (row.head, row(1)))
  }

  /** The lease of a sequence is held by a run for two minutes, or by none. */
  private def held(sequence: String, by: Option[String]): Unit = asSuperuser { c =>
    update(
      c,
      by.fold(
        "UPDATE control.source_lease SET holder_run_id = NULL, instance_id = NULL, " +
          "acquired_at = NULL, expires_at = NULL WHERE lease_key = ?"
      )(run =>
        s"UPDATE control.source_lease SET holder_run_id = '$run', instance_id = 'host:1:0', " +
          "epoch = epoch + 1, acquired_at = now(), expires_at = now() + interval '2 minutes' " +
          "WHERE lease_key = ?"
      ),
      sequence
    ) shouldBe 1
  }: Unit

  private def lastRunOf(of: Source): String = asSuperuser { c =>
    query(
      c,
      "SELECT run_id::text FROM control.ingestion_run WHERE source_id = ? " +
        "ORDER BY started_at DESC, run_id DESC LIMIT 1",
      of.id.value
    ).head.head
  }

  private val NothingDue =
    "No sequence of the control plane is due: none has a last batch that was committed " +
      "longer ago than half the time that its table keeps its log for and that no run has " +
      "looked at since. No table was opened."

  test(
    "save-state --source saves the state of every sequence of a source, each in a run of its " +
      "own, and asked again says that they are saved and writes nothing"
  ) {
    val of = files.mergedSource(newSourceId())
    drop(of, "o1.csv", "id,amount\n1,10\n2,20\n")
    ok(ran("run", of))
    ok(ran("run", of, "--layer", "silver"))
    val (bronze, silver) = (s"${of.id.value}/bronze", s"${of.id.value}/silver")
    val before = Seq("bronze", "silver").map(layer => operationsOf(tableOf(of, layer)))

    val saved = ok(save("--source", of.id.value))

    saved.lines should have size 2
    Seq(bronze, silver).zip(saved.lines).zip(before).foreach { case ((sequence, line), log) =>
      line should fullyMatch regex
        s"The run \\S+ looked at the table at file:\\S+\\. The state of $sequence under its " +
        s"batch #1 was saved in the table, at its version ${log.size}, from the commit of " +
        "that batch\\."
      foundOf(sequence) shouldBe Seq(("1", "saved", "commit"))
    }
    // One commit in each table, which says the state and changes nothing else of it.
    Seq("bronze", "silver").zip(before).foreach { case (layer, log) =>
      operationsOf(tableOf(of, layer)) shouldBe log :+ "Manual Update"
    }
    savesOf(of) shouldBe Seq(bronze -> "SUCCEEDED", silver -> "SUCCEEDED")

    // Asked again: saved, and by what; nothing is said to a table, nor written down again.
    val again = ok(save("--source", of.id.value))
    Seq(bronze, silver).zip(again.lines).foreach { case (sequence, line) =>
      line should fullyMatch regex
        s"The run \\S+ looked at the table at file:\\S+\\. The state of $sequence under its " +
        "batch #1 is saved in the table \\(commit\\)\\."
      foundOf(sequence) shouldBe Seq(("1", "saved", "commit"))
    }
    Seq("bronze", "silver").zip(before).foreach { case (layer, log) =>
      operationsOf(tableOf(of, layer)) shouldBe log :+ "Manual Update"
    }
    // And the source goes on.
    drop(of, "o2.csv", "id,amount\n3,30\n")
    ok(ran("run", of))
    ok(ran("run", of, "--layer", "silver"))
  }

  test(
    "save-state --due saves the sequences whose last batch is past half the time that its " +
      "table keeps its log for, of whichever source, and opens nothing where none is"
  ) {
    val (first, second, recent) = (inBronze(), inBronze(), inBronze())
    val sequences = Seq(first, second, recent).map(of => s"${of.id.value}/bronze")
    val logs = Seq(first, second, recent).map(of => operationsOf(tableOf(of)))

    // Nothing is due: no table is opened, and no session of Spark is made for it.
    val none = ok(save("--due"))
    none.lines shouldBe Seq(NothingDue)
    SparkSession.getDefaultSession shouldBe empty
    sequences.flatMap(foundOf) shouldBe empty

    // Delta keeps the log of a table for thirty days unless the table says another: fifteen
    // days and an hour is past half, and fourteen days is not.
    committed(sequences.head, "15 days 1 hour")
    committed(sequences(1), "40 days")
    committed(sequences(2), "14 days")

    val saved = ok(save("--due"))

    saved.lines.head shouldBe
      "2 sequences are due: the commit of the last batch of each, which says its state, is " +
      "past half the time that its table keeps its log for."
    saved.lines.tail should have size 2
    sequences.take(2).zip(logs).foreach { case (sequence, log) =>
      exactly(1, saved.lines.tail) should fullyMatch regex
        s"The run \\S+ looked at the table at file:\\S+\\. The state of $sequence under its " +
        s"batch #1 was saved in the table, at its version ${log.size}, from the commit of " +
        "that batch\\."
      foundOf(sequence) shouldBe Seq(("1", "saved", "commit"))
    }
    // The one that is not due was not looked at.
    foundOf(sequences(2)) shouldBe empty
    operationsOf(tableOf(recent)) shouldBe logs(2)
    savesOf(recent) shouldBe empty

    // Once looked at, a sequence is due no more: the next day finds nothing.
    ok(save("--due")).lines shouldBe Seq(NothingDue)
    operationsOf(tableOf(first)) shouldBe logs.head :+ "Manual Update"

    // A batch more is a commit more, which says its state: the sequence is due again once that
    // one is old.
    drop(first, "f2.csv", "id,name\n2,b\n")
    ok(ran("run", first))
    ok(save("--due")).lines shouldBe Seq(NothingDue)
    committed(sequences.head, "16 days")
    val later = ok(save("--due"))
    later.lines.head should startWith("1 sequence is due: ")
    foundOf(sequences.head) shouldBe Seq(("1", "saved", "commit"), ("2", "saved", "commit"))
  }

  test(
    "save-state --due goes by the time that a table was last found to keep its log for, " +
      "where a run has looked at it"
  ) {
    val of = inBronze()
    val sequence = s"${of.id.value}/bronze"
    // The table keeps its log for two days, as whoever owns it says: a statement of SQL in a
    // session of the profile. The engine sets it for no table. Delta has a table keep its log
    // for no less than its files.
    val profile = ConfigLoader.loadProfile(files.validProfile).value.value
    val session = RunSession.open(RunSession.settings(profile, of.id))
    try
      session.sql(
        s"ALTER TABLE delta.`${tableOf(of).toUri}` SET TBLPROPERTIES " +
          "('delta.logRetentionDuration' = 'interval 2 days', " +
          "'delta.deletedFileRetentionDuration' = 'interval 2 days')"
      ): Unit
    finally RunSession.close(session)
    // A look at the table writes down what it found of its log.
    ok(save("--source", of.id.value))
    foundOf(sequence) shouldBe Seq(("1", "saved", "commit"))

    drop(of, "f2.csv", "id,name\n2,b\n")
    ok(ran("run", of))
    // A day and an hour is past half of two days, and is far from half of thirty.
    committed(sequence, "23 hours")
    ok(save("--due")).lines shouldBe Seq(NothingDue)
    committed(sequence, "25 hours")

    val saved = ok(save("--due"))

    saved.lines.head should startWith("1 sequence is due: ")
    foundOf(sequence) shouldBe Seq(("1", "saved", "commit"), ("2", "saved", "commit"))
  }

  test(
    "save-state --due skips a sequence whose lease a run holds, says it, and saves the " +
      "others; its code says that one was skipped"
  ) {
    val (busy, free) = (inBronze(), inBronze())
    val (ofBusy, ofFree) = (s"${busy.id.value}/bronze", s"${free.id.value}/bronze")
    Seq(ofBusy, ofFree).foreach(committed(_, "20 days"))
    val holder = lastRunOf(busy)
    held(ofBusy, Some(holder))

    val saved = save("--due")

    saved.exit shouldBe Main.Exit.SkippedLocked
    saved.err shouldBe empty
    saved.lines.head should startWith("2 sequences are due: ")
    exactly(1, saved.lines) should fullyMatch regex
      s"The run \\S+ of ${busy.id.value} was skipped: the run $holder holds the lease of " +
      s"$ofBusy until \\S+, unless it is renewed\\. Nothing of $ofBusy was saved: the batch " +
      "that the run commits says its state, and save-state can be asked again once it has " +
      "ended\\."
    exactly(1, saved.lines) should include(s"The state of $ofFree under its batch #1 was saved")
    foundOf(ofBusy) shouldBe empty
    foundOf(ofFree) shouldBe Seq(("1", "saved", "commit"))
    savesOf(busy) shouldBe Seq(ofBusy -> "SKIPPED_LOCKED")

    // Once the run has ended, the one that was skipped is as due as it was.
    held(ofBusy, None)
    val later = ok(save("--due"))
    later.lines.head should startWith("1 sequence is due: ")
    foundOf(ofBusy) shouldBe Seq(("1", "saved", "commit"))
  }

  test(
    "save-state --due says a sequence that is due and whose source the configuration has no " +
      "longer, with how to save it, saves the others, and ends in 4"
  ) {
    val (gone, there) = (inBronze(), inBronze())
    val (ofGone, ofThere) = (s"${gone.id.value}/bronze", s"${there.id.value}/bronze")
    Seq(ofGone, ofThere).foreach(committed(_, "20 days"))
    val file = Using.resource(Files.list(files.sources)) {
      _.iterator.asScala
        .find(path => new String(Files.readAllBytes(path), UTF_8).contains(gone.id.value))
        .get
    }
    val kept = Files.readAllBytes(file)
    Files.delete(file)

    // Back afterwards as the message says: as it was, and disabled.
    val saved =
      try save("--due")
      finally Files.write(file, kept ++ "enabled: false\n".getBytes(UTF_8)): Unit

    saved.exit shouldBe Main.Exit.Permanent
    saved.errors should have size 1
    saved.errors.head should fullyMatch regex
      s"error: the state of $ofGone under its batch #1 is due to be saved, since \\S+ \\(its " +
      s"table is taken to keep its log for 30d\\), and was not: there is no source " +
      s"${gone.id.value} in \\S+\\. Put the source back as it was, disabled \\(enabled: " +
      s"false\\) if it is not to run, and run save-state --source ${gone.id.value}\\."
    exactly(1, saved.lines) should include(s"The state of $ofThere under its batch #1 was saved")
    foundOf(ofGone) shouldBe empty

    // With the source back, disabled, what the message says saves it, and nothing is due.
    ok(save("--source", gone.id.value))
    foundOf(ofGone) shouldBe Seq(("1", "saved", "commit"))
    ok(save("--due")).lines shouldBe Seq(NothingDue)
  }
}
