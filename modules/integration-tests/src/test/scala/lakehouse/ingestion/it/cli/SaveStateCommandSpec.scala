package lakehouse.ingestion.it.cli

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.{Main, RunSession}
import lakehouse.ingestion.core.config.{ConfigLoader, Source}
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CoordinationSchema, DeploymentFiles, LocalSparkSuite}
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

  /** The hash of the configuration that a run was recorded with. */
  private def configOf(run: String): String = asSuperuser { c =>
    query(c, "SELECT config_hash FROM control.ingestion_run WHERE run_id = ?::uuid", run).head.head
  }

  private def lastRunOf(of: Source): String = asSuperuser { c =>
    query(
      c,
      "SELECT run_id::text FROM control.ingestion_run WHERE source_id = ? " +
        "ORDER BY started_at DESC, run_id DESC LIMIT 1",
      of.id.value
    ).head.head
  }

  private val NothingDue =
    "No sequence of the control plane is due: none has a last batch that no run has looked " +
      "at, and that was committed longer ago than half the time that its table keeps its log " +
      "for, or to a table that no run has looked at yet. No table was opened."

  private def dueLine(sequences: Int): String =
    (if (sequences == 1) "1 sequence is" else s"$sequences sequences are") +
      " due: no run has looked at the last batch of each, whose commit says its state, and " +
      "that commit is past half the time that its table keeps its log for, or no run has " +
      "looked at its table yet."

  /**
   * Nothing is due from here on but what the test makes so: a table that no run has looked at
   * is due at once, and the sources of the tests before this one have theirs looked at.
   */
  private def settled(): Unit = {
    ok(save("--due"))
    ok(save("--due")).lines shouldBe Seq(NothingDue): Unit
  }

  /**
   * The table keeps its log for `time`, as whoever owns it says: a statement of SQL in a
   * session of the profile. The engine sets it for no table. Delta has a table keep its log for
   * no less than its files.
   */
  private def keepsItsLog(of: Source, time: String): Unit = {
    val profile = ConfigLoader.loadProfile(files.validProfile).value.value
    val session = RunSession.open(RunSession.settings(profile, of.id))
    try
      session.sql(
        s"ALTER TABLE delta.`${tableOf(of).toUri}` SET TBLPROPERTIES " +
          s"('delta.logRetentionDuration' = 'interval $time', " +
          s"'delta.deletedFileRetentionDuration' = 'interval $time')"
      ): Unit
    finally RunSession.close(session)
  }

  private def oneMore(of: Source, n: Int): Unit = {
    drop(of, s"f$n.csv", s"id,name\n$n,a\n")
    ok(ran("run", of)): Unit
  }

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
    val all = Seq(first, second, recent)
    val sequences = all.map(of => s"${of.id.value}/bronze")
    // Their tables are looked at once, which writes down for how long each keeps its log, and
    // each has a batch more, whose commit says its state.
    settled()
    all.foreach(oneMore(_, 2))
    val logs = all.map(of => operationsOf(tableOf(of)))
    val looked = Seq(("1", "saved", "commit"))
    sequences.map(foundOf) shouldBe Seq(looked, looked, looked)

    // Nothing is due: no table is opened, and no session of Spark is made for it.
    val none = ok(save("--due"))
    none.lines shouldBe Seq(NothingDue)
    SparkSession.getDefaultSession shouldBe empty
    sequences.map(foundOf) shouldBe Seq(looked, looked, looked)

    // Delta keeps the log of a table for thirty days unless the table says another: fifteen
    // days and an hour is past half, and fourteen days is not.
    committed(sequences.head, "15 days 1 hour")
    committed(sequences(1), "40 days")
    committed(sequences(2), "14 days")

    val saved = ok(save("--due"))

    saved.lines.head shouldBe dueLine(2)
    saved.lines.tail should have size 2
    sequences.take(2).zip(logs).foreach { case (sequence, log) =>
      exactly(1, saved.lines.tail) should fullyMatch regex
        s"The run \\S+ looked at the table at file:\\S+\\. The state of $sequence under its " +
        s"batch #2 was saved in the table, at its version ${log.size}, from the commit of " +
        "that batch\\."
      foundOf(sequence) shouldBe looked :+ (("2", "saved", "commit"))
    }
    // The one that is not due was not looked at.
    foundOf(sequences(2)) shouldBe looked
    operationsOf(tableOf(recent)) shouldBe logs(2)
    savesOf(recent) should have size 1

    // Once looked at, a sequence is due no more: the next day finds nothing.
    ok(save("--due")).lines shouldBe Seq(NothingDue)
    operationsOf(tableOf(first)) shouldBe logs.head :+ "Manual Update"

    // A batch more is a commit more, which says its state: the sequence is due again once that
    // one is old.
    oneMore(first, 3)
    ok(save("--due")).lines shouldBe Seq(NothingDue)
    committed(sequences.head, "16 days")
    val later = ok(save("--due"))
    later.lines.head shouldBe dueLine(1)
    foundOf(sequences.head).map(_._1) shouldBe Seq("1", "2", "3")
    settled()
  }

  test(
    "save-state --due saves at once a sequence whose table no run has looked at: a table " +
      "that keeps its log for seven days is not taken to keep it for the thirty of Delta"
  ) {
    settled()
    val of = inBronze()
    val sequence = s"${of.id.value}/bronze"
    // Seven days, as a deployment that erases the data of a person has its tables, and no
    // look of the engine at the table since: nothing has written down what it keeps.
    keepsItsLog(of, "7 days")
    foundOf(sequence) shouldBe empty
    // Four days is past half of seven, and far from half of thirty.
    committed(sequence, "4 days")

    val saved = ok(save("--due"))

    saved.lines.head shouldBe dueLine(1)
    exactly(1, saved.lines.tail) should include(
      s"The state of $sequence under its batch #1 was saved in the table"
    )
    foundOf(sequence) shouldBe Seq(("1", "saved", "commit"))

    // The look wrote down what the table keeps: its next batch is due by the seven days.
    oneMore(of, 2)
    committed(sequence, "3 days")
    ok(save("--due")).lines shouldBe Seq(NothingDue)
    committed(sequence, "4 days")
    ok(save("--due")).lines.head shouldBe dueLine(1)
    foundOf(sequence) shouldBe Seq(("1", "saved", "commit"), ("2", "saved", "commit"))
  }

  test(
    "save-state --due saves at once a sequence whose table no run has looked at, however " +
      "young its last batch, and once: the days after it open nothing"
  ) {
    settled()
    val of = inBronze()
    val sequence = s"${of.id.value}/bronze"
    val log = operationsOf(tableOf(of))

    val saved = ok(save("--due"))

    saved.lines.head shouldBe dueLine(1)
    foundOf(sequence) shouldBe Seq(("1", "saved", "commit"))
    operationsOf(tableOf(of)) shouldBe log :+ "Manual Update"
    ok(save("--due")).lines shouldBe Seq(NothingDue)
    SparkSession.getDefaultSession shouldBe empty
    operationsOf(tableOf(of)) shouldBe log :+ "Manual Update"
  }

  test(
    "save-state --due goes by the time that a table was last found to keep its log for, " +
      "where a run has looked at it"
  ) {
    settled()
    val of = inBronze()
    val sequence = s"${of.id.value}/bronze"
    // Two days, and a look at the table, which writes down what it found of its log.
    keepsItsLog(of, "2 days")
    ok(save("--source", of.id.value))
    foundOf(sequence) shouldBe Seq(("1", "saved", "commit"))

    oneMore(of, 2)
    // A day and an hour is past half of two days, and is far from half of thirty.
    committed(sequence, "23 hours")
    ok(save("--due")).lines shouldBe Seq(NothingDue)
    committed(sequence, "25 hours")

    val saved = ok(save("--due"))

    saved.lines.head shouldBe dueLine(1)
    foundOf(sequence) shouldBe Seq(("1", "saved", "commit"), ("2", "saved", "commit"))
  }

  test(
    "save-state --due skips a sequence whose lease a run holds, says it, and saves the " +
      "others; its code says that one was skipped"
  ) {
    settled()
    val (busy, free) = (inBronze(), inBronze())
    val (ofBusy, ofFree) = (s"${busy.id.value}/bronze", s"${free.id.value}/bronze")
    Seq(ofBusy, ofFree).foreach(committed(_, "20 days"))
    val holder = lastRunOf(busy)
    held(ofBusy, Some(holder))

    val saved = save("--due")

    saved.exit shouldBe Main.Exit.SkippedLocked
    saved.err shouldBe empty
    saved.lines.head shouldBe dueLine(2)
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
    later.lines.head shouldBe dueLine(1)
    foundOf(ofBusy) shouldBe Seq(("1", "saved", "commit"))
  }

  test(
    "save-state --due saves a sequence that is due and whose source the configuration has no " +
      "longer, in the table that the control plane has its last batch in, and ends in 0"
  ) {
    settled()
    val (gone, there) = (inBronze(), inBronze())
    val (ofGone, ofThere) = (s"${gone.id.value}/bronze", s"${there.id.value}/bronze")
    Seq(ofGone, ofThere).foreach(committed(_, "20 days"))
    val log = operationsOf(tableOf(gone))
    val committedWith = configOf(lastRunOf(gone))
    val file = Using.resource(Files.list(files.sources)) {
      _.iterator.asScala
        .find(path => new String(Files.readAllBytes(path), UTF_8).contains(gone.id.value))
        .get
    }
    val kept = Files.readAllBytes(file)
    Files.delete(file)

    try {
      val saved = ok(save("--due"))

      saved.lines.head shouldBe dueLine(2)
      exactly(1, saved.lines) should fullyMatch regex
        s"There is no source ${gone.id.value} in \\S+: what is due of it is saved in the " +
        "table that its last batch was committed to, as the control plane has it\\."
      Seq(ofGone, ofThere).foreach { sequence =>
        exactly(1, saved.lines) should include(
          s"The state of $sequence under its batch #1 was saved in the table"
        )
        foundOf(sequence) shouldBe Seq(("1", "saved", "commit"))
      }
      // In its table, by a run of its own that is recorded with the configuration that its
      // last batch was committed with.
      operationsOf(tableOf(gone)) shouldBe log :+ "Manual Update"
      savesOf(gone) shouldBe Seq(ofGone -> "SUCCEEDED")
      configOf(lastRunOf(gone)) shouldBe committedWith

      // A source that was retired is due no more: the days after it open nothing.
      ok(save("--due")).lines shouldBe Seq(NothingDue)
    } finally Files.write(file, kept): Unit
  }

  test(
    "save-state --due writes down once a sequence that is due and whose table is no longer " +
      "there, says it and ends in 0; the days after it open nothing, and the view says it"
  ) {
    settled()
    val (gone, there) = (inBronze(), inBronze())
    val (ofGone, ofThere) = (s"${gone.id.value}/bronze", s"${there.id.value}/bronze")
    Seq(ofGone, ofThere).foreach(committed(_, "20 days"))
    // The table of one is deleted, and its registry reset, as the guide has a table removed.
    val table = tableOf(gone)
    val key = s"file:${table.toRealPath()}"
    LocalSparkSuite.deleteRecursively(table)
    val reset = lakehouse.ingestion.it.support.ControlPlaneSchema.command(
      Map("MAINTENANCE_PASSWORD" -> pg.password(CoordinationSchema.MaintenanceRole))
    )(
      "maintain-table",
      "reset",
      "--table",
      key,
      "--profile",
      files.validProfile.toString,
      "--password",
      "env:MAINTENANCE_PASSWORD",
      "--reason",
      "the table was removed"
    )
    withClue(reset.err)(reset.exit shouldBe Main.Exit.Ok)

    val saved = ok(save("--due"))

    saved.lines.head shouldBe dueLine(2)
    exactly(1, saved.lines) should include(
      s"The state of $ofGone under its batch #1 was NOT saved: the control plane has that " +
        "batch as committed to the table"
    )
    exactly(1, saved.lines) should include("and there is no table there. It is written down")
    foundOf(ofGone) shouldBe Seq(("1", "no table", "-"))
    foundOf(ofThere) shouldBe Seq(("1", "saved", "commit"))
    savesOf(gone) shouldBe Seq(ofGone -> "SUCCEEDED")
    Files.exists(table) shouldBe false

    // Written once: it is due no more, and what is due opens nothing the days after.
    ok(save("--due")).lines shouldBe Seq(NothingDue)
    foundOf(ofGone) should have size 1
    asSuperuser { c =>
      query(
        c,
        "SELECT state, coalesce(to_save, '-') FROM observability.saved_states WHERE sequence = ?",
        ofGone
      )
    } shouldBe Seq(Seq("no table", "-"))
  }
}
