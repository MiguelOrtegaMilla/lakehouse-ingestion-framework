package lakehouse.ingestion.it.cli

import java.nio.file.{Files, Path}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import io.delta.storage.HDFSLogStore
import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control.{Layer, LeaseKey, LeaseTiming, OperatorRequest}
import lakehouse.ingestion.engine.control.{LeasedRun, Leases}
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite.EmptyCommit
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{
  CoordinationSchema,
  DeploymentFiles,
  LocalSparkSuite,
  TakenAtItsWord
}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `maintain-table` from end to end, as an operator runs it: the configuration of a
 * deployment, the real coordination database reached as the role of maintenance, real tables
 * in the lake, and the exit code of each of its outcomes (discovery §14.1). A tainted table is
 * tainted by a commit that Delta's own LogStore makes, and its run names the command that mends
 * it. `TableMaintenanceSpec` has what each operation does to a table.
 */
final class MaintainTableCommandSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with RunCommandQueries
    with CommandLedger {

  private lazy val files = new DeploymentFiles(pg, Files.createTempDirectory("maintain-command-"))
  override protected def deployment: DeploymentFiles = files
  import files.{arguments, drop, validProfile}

  override def afterAll(): Unit =
    try files.close()
    finally super.afterAll()

  private val operator =
    OperatorRequest.of(sys.props.getOrElse("user.name", ""), "x").toOption.get.requestedBy

  /** Where the command is told the password of the role of maintenance is. */
  private lazy val maintenancePassword =
    Map("MAINTENANCE_PASSWORD" -> pg.password(CoordinationSchema.MaintenanceRole))

  private def fileSource(): Source = files.fileSource(newSourceId())

  private def run(of: Source): Ran = command(Map.empty)(arguments(of): _*)

  private def maintain(
      operation: String,
      table: String,
      reason: String = "its log was looked at, and it is right",
      profile: Path = validProfile,
      environment: Map[String, String] = maintenancePassword
  ): Ran =
    command(environment)(
      "maintain-table",
      operation,
      "--profile",
      profile.toString,
      "--password",
      "env:MAINTENANCE_PASSWORD",
      "--table",
      table,
      "--reason",
      reason
    )

  private def alignEpochs(
      keys: Seq[String],
      reason: String = "the control plane was made anew",
      profile: Path = validProfile,
      environment: Map[String, String] = maintenancePassword
  ): Ran =
    command(environment)(
      Seq(
        "maintain-table",
        "align-epochs",
        "--profile",
        profile.toString,
        "--password",
        "env:MAINTENANCE_PASSWORD",
        "--reason",
        reason
      ) ++ keys: _*
    )

  /** An epoch of a key that another control plane announced, and that the store has in force. */
  private def rememberedOfAnother(key: LeaseKey, epoch: Long): Unit =
    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
      update(
        c,
        "INSERT INTO delta_coordination.writer_epoch (epoch_key, epoch) VALUES (?, ?)",
        key.value,
        Long.box(epoch)
      )
    } shouldBe 1: Unit

  private def epochOfTheLease(key: LeaseKey): Option[Long] =
    database.run(Leases.find(_, key)).map(_.epoch)

  /** The rows of the maintenance log of a key: operation, who, why, the epoch, and from which. */
  private def alignmentsOf(key: LeaseKey): Seq[Seq[String]] =
    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
      query(
        c,
        "SELECT operation, requested_by, reason, detail ->> 'epoch', " +
          "detail ->> 'numbered_from' FROM delta_coordination.maintenance_log " +
          "WHERE epoch_key = ? AND table_uri IS NULL ORDER BY entry_id",
        key.value
      )
    }

  private def bronzeOf(of: Source): Path =
    files.lake.resolve(s"bronze/${of.id.value.replace('.', '/')}")

  /** The highest version in the log of a table. */
  private def versionOf(table: Path): Long =
    Using.resource(Files.list(table.resolve("_delta_log")))(
      _.iterator.asScala
        .map(_.getFileName.toString)
        .collect { case name if name.matches("\\d{20}\\.json") => name.take(20).toLong }
        .max
    )

  /** A commit made by a process with Delta's own LogStore, which coordinates nothing. */
  private def foreignCommit(table: Path, version: Long, actions: String*): Unit = {
    val conf = new Configuration()
    new HDFSLogStore(conf).write(
      new HadoopPath(table.resolve(f"_delta_log/$version%020d.json").toUri),
      actions.iterator.asJava,
      false,
      conf
    )
  }

  /**
   * A table made by a process with Delta's own LogStore, at its first version.
   *
   * @param columns the names of its columns, each of text
   */
  private def madeElsewhere(table: Path, id: String, columns: String*): Unit = {
    Files.createDirectories(table.resolve("_delta_log"))
    val fields = columns
      .map(name =>
        s"""{\\"name\\":\\"$name\\",\\"type\\":\\"string\\",""" +
          """\"nullable\":true,\"metadata\":{}}"""
      )
      .mkString(",")
    foreignCommit(
      table,
      0L,
      """{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}""",
      s"""{"metaData":{"id":"$id","format":{"provider":"parquet",""" +
        s""""options":{}},"schemaString":"{\\"type\\":\\"struct\\",\\"fields\\":[$fields]}",""" +
        """"partitionColumns":[],"configuration":{},"createdTime":1763200000000}}"""
    )
  }

  /** A copy of a table of the lake at another path of it, files and log. */
  private def copied(table: Path, to: Path): Path = {
    Using.resource(Files.walk(table)) { all =>
      all.iterator.asScala.foreach { file =>
        val target = to.resolve(table.relativize(file).toString)
        if (Files.isDirectory(file)) Files.createDirectories(target): Unit
        else Files.copy(file, target): Unit
      }
    }
    to
  }

  /** The rows of the maintenance log of the table at `uri`: operation, who, why, and a field. */
  private def loggedOf(uri: String, field: String): Seq[Seq[String]] = asSuperuser { c =>
    query(
      c,
      "SELECT operation, requested_by, reason, detail ->> ? " +
        "FROM delta_coordination.maintenance_log WHERE table_uri = ? ORDER BY entry_id",
      field,
      uri
    )
  }

  /** The key of a table, as the LogStore and the error of a run name it. */
  private def keyOf(table: Path): String = s"file:${table.toRealPath()}"

  // ---------------------------------------------------------------------------------------------

  test("a tainted table is adopted again by the command its run names, and its runs go on") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    run(orders).exit shouldBe Main.Exit.Ok

    val bronze = bronzeOf(orders)
    foreignCommit(bronze, versionOf(bronze) + 1, EmptyCommit)
    drop(orders, "b.csv", "id\n2\n")
    val refused = run(orders)
    refused.exit shouldBe Main.Exit.Permanent
    val error = said(refused).mkString("\n")
    error should include("is tainted")

    // The command is said whole, with the table: an operator copies it.
    val named = """maintain-table readopt --table (\S+) --profile""".r
      .findFirstMatchIn(error)
      .map(_.group(1))
      .getOrElse(fail(s"the error names no command: $error"))
    named shouldBe keyOf(bronze)

    val mended = maintain("readopt", named, reason = "the empty commit was an operator's test")

    withClue(mended.err)(mended.exit shouldBe Main.Exit.Ok)
    mended.out should include(s"$named was adopted again at version ${versionOf(bronze)}")
    mended.out should include("its taint was cleared: ")
    mended.out should include(
      s"recorded in the maintenance log, as asked by $operator: the empty commit was an " +
        "operator's test"
    )
    val logged = loggedOf(named, "cleared_taint")
    logged.map(_.take(3)) shouldBe
      Seq(Seq("readopt", operator, "the empty commit was an operator's test"))
    logged.head(3) should not be null

    // The batch that the refused run planned is committed by the next one.
    run(orders).exit shouldBe Main.Exit.Ok
    batchesOf(orders) shouldBe Seq("1" -> "COMMITTED", "2" -> "COMMITTED")
    assertLedger(orders)
  }

  /** The command that the error of a run names for a table, whole: the table that it names. */
  private def namedBy(refused: Ran, operation: String): String = {
    val error = said(refused).mkString("\n")
    s"""maintain-table $operation --table (\\S+) --profile <file> --password <reference> --reason <text>""".r
      .findFirstMatchIn(error)
      .map(_.group(1))
      .getOrElse(fail(s"the error names no command: $error"))
  }

  test("a table that the registry does not know is adopted by the command its run names") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    run(orders).exit shouldBe Main.Exit.Ok
    val bronze = bronzeOf(orders)
    // The registry of the table is lost, as that of a lake that was kept is with a
    // coordination database that was made anew.
    asSuperuser { c =>
      update(c, "DELETE FROM delta_coordination.commit_entry WHERE table_uri = ?", keyOf(bronze))
      update(
        c,
        "DELETE FROM delta_coordination.coordinated_table WHERE table_uri = ?",
        keyOf(bronze)
      ) shouldBe 1
    }

    drop(orders, "b.csv", "id\n2\n")
    val refused = run(orders)
    refused.exit shouldBe Main.Exit.Permanent
    said(refused).mkString("\n") should include(
      s"${keyOf(bronze)} is not a coordinated table: it was not created through this LogStore " +
        "and has not been adopted, or this is not the path it is registered under. Once what " +
        "is at that path has been looked at, and its writers are stopped, a table that the " +
        "engine made is given to the LogStore with: lakehouse-ingestion maintain-table adopt " +
        s"--table ${keyOf(bronze)} --profile <file> --password <reference> --reason <text>. " +
        "Nothing was committed to it"
    )
    val named = namedBy(refused, "adopt")
    named shouldBe keyOf(bronze)

    val adopted = maintain("adopt", named, reason = "the registry was made anew")
    withClue(adopted.err)(adopted.exit shouldBe Main.Exit.Ok)

    // The batch that the refused run planned is committed by the next one.
    run(orders).exit shouldBe Main.Exit.Ok
    batchesOf(orders) shouldBe Seq("1" -> "COMMITTED", "2" -> "COMMITTED")
    assertLedger(orders)
  }

  /** The last version of a table, as the files of its log say it. */
  private def lastVersionOf(table: Path): Long =
    Using.resource(Files.list(table.resolve("_delta_log")))(
      _.iterator.asScala.count(_.getFileName.toString.endsWith(".json")) - 1L
    )

  test("a table that is gone under its registry is reset by the command its run names") {
    val reset = s"If the table is gone, and is to be made again, its registry is reset with: " +
      "lakehouse-ingestion maintain-table reset --table %s --profile <file> --password " +
      "<reference> --reason <text>. If it is there, with a log that was cut short, it is " +
      "adopted again as it stands, once its log has been looked at, with readopt in place of " +
      "reset. Nothing was committed to it"

    /**
     * The table of a source is deleted, and its next runs refused, each with the command that
     * mends what it refuses for, until one makes the table again: the LogStore refuses a table
     * that its registry knows more of than its log has, and the run a table that has less than
     * the control plane wrote to it (ADR-0037 §7), whichever is met first.
     *
     * @param registryFirst whether the LogStore is the first to refuse: it is for a table whose
     *   commits the registry has, which is asked for them when the table is read; and the
     *   second for one that was adopted, which is refused where it is written
     */
    def goneAndReset(orders: Source, said: String => String, registryFirst: Boolean): Unit = {
      val bronze = bronzeOf(orders)
      val uri = keyOf(bronze)
      LocalSparkSuite.deleteRecursively(bronze)
      drop(orders, s"${java.util.UUID.randomUUID()}.csv", "id\n2\n")

      def registryIsReset(): Unit = {
        val refused = run(orders)
        refused.exit shouldBe Main.Exit.Permanent
        this.said(refused).mkString("\n") should include(said(uri) + " " + reset.format(uri))
        namedBy(refused, "reset") shouldBe uri
        val mended = maintain("reset", uri, reason = "the table was deleted to be made again")
        withClue(mended.err)(mended.exit shouldBe Main.Exit.Ok): Unit
      }
      // The table has less than the control plane wrote to it: the run plans nothing until an
      // operator answers for the table as it is, with the command that the run names.
      def stateIsReset(): Unit = {
        val behind = run(orders)
        behind.exit shouldBe Main.Exit.Permanent
        val why = this.said(behind).mkString("\n")
        why should include(
          "is not there, and the control plane of this run has #1 as the last batch"
        )
        why should include(s"reset-state --source ${orders.id} --reason <text>")
        Files.exists(bronze) shouldBe false
        val answered = command(Map.empty)(
          "reset-state",
          "--profile",
          validProfile.toString,
          "--sources",
          files.sources.toString,
          "--source",
          orders.id.value,
          "--reason",
          "the table was deleted to be made again",
          "--keep-watermark"
        )
        withClue(answered.err)(answered.exit shouldBe Main.Exit.Ok): Unit
      }
      if (registryFirst) { registryIsReset(); stateIsReset() }
      else { stateIsReset(); registryIsReset() }
      // The table is then made again by the next run, with the file that the refused runs
      // left unread.
      val again = run(orders)
      withClue(again.err)(again.exit shouldBe Main.Exit.Ok)
      Files.isDirectory(bronze.resolve("_delta_log")) shouldBe true: Unit
    }

    // A table that was made through the LogStore: the registry has its commits.
    val made = fileSource()
    drop(made, "a.csv", "id\n1\n")
    run(made).exit shouldBe Main.Exit.Ok
    val last = lastVersionOf(bronzeOf(made))
    goneAndReset(
      made,
      uri =>
        s"version $last of $uri is committed and acknowledged, and its file is not in the log: it " +
          "was deleted, or this is not the storage its writers use. If the table was dropped, " +
          "reset its registry.",
      registryFirst = true
    )

    // A table that was adopted: the registry has the version that it was adopted at.
    val adopted = fileSource()
    drop(adopted, "a.csv", "id\n1\n")
    run(adopted).exit shouldBe Main.Exit.Ok
    val uri = keyOf(bronzeOf(adopted))
    asSuperuser { c =>
      update(c, "DELETE FROM delta_coordination.commit_entry WHERE table_uri = ?", uri)
      update(c, "DELETE FROM delta_coordination.coordinated_table WHERE table_uri = ?", uri)
    }
    maintain("adopt", uri, reason = "the registry was made anew").exit shouldBe Main.Exit.Ok
    val adoptedAt = lastVersionOf(bronzeOf(adopted))
    goneAndReset(
      adopted,
      uri =>
        s"$uri is being written from an earlier version than its registry knows: the table " +
          s"was adopted at version $adoptedAt. If the table was deleted and created again, reset its " +
          "registry first.",
      registryFirst = false
    )
  }

  test("a table made without the LogStore is adopted with the id of its first commit, once") {
    val elsewhere = files.lake.resolve("bronze/made_elsewhere")
    // With the columns that the engine adds to every row: a table that a run can write.
    madeElsewhere(elsewhere, "5f3c2a1e-made-elsewhere", "id", "_run_id", "_batch_seq", "_source_id")
    val uri = keyOf(elsewhere)

    val adopted = maintain("adopt", uri, reason = "made by the team before go-live")

    withClue(adopted.err)(adopted.exit shouldBe Main.Exit.Ok)
    adopted.out should include(
      s"$uri was adopted at version 0, with the id 5f3c2a1e-made-elsewhere"
    )
    loggedOf(uri, "delta_table_id") shouldBe
      Seq(Seq("adopt", operator, "made by the team before go-live", "5f3c2a1e-made-elsewhere"))

    // Registered by then: refused, and nothing more is recorded.
    val again = maintain("adopt", uri)
    again.exit shouldBe Main.Exit.Permanent
    said(again).head should include("is registered already")
    said(again).head should endWith("Nothing was changed")
    loggedOf(uri, "version") should have size 1
  }

  test("a table without the columns of the engine is not adopted, and is told which it lacks") {
    val refusedAs = "which the engine adds to every row of a table of a source. It is not a " +
      "table that the engine made, and no run could write it: an adoption gives a table to " +
      "the engine, which writes it from then on. A table that somebody else made stays " +
      "theirs, and the source is given a table of its own. Nothing was changed"
    // A table of somebody else: with columns of its own, and none of the engine's.
    val theirs = files.lake.resolve("bronze/of_another_team")
    madeElsewhere(theirs, "0d1e2f3a-theirs", "id", "amount")
    val refused = maintain("adopt", keyOf(theirs), reason = "the run was refused")

    refused.exit shouldBe Main.Exit.Permanent
    said(refused) shouldBe Seq(
      s"error: ${keyOf(theirs)} is not adopted: it lacks the columns _run_id, _batch_seq, " +
        s"_source_id, $refusedAs"
    )
    refused.out shouldBe empty
    loggedOf(keyOf(theirs), "version") shouldBe empty

    // One column is enough, and a name of another case is the column: Delta takes it for it.
    val nearly = files.lake.resolve("bronze/nearly")
    madeElsewhere(nearly, "0d1e2f3a-nearly", "id", "_RUN_ID", "_source_id")
    val lacking = maintain("adopt", keyOf(nearly))
    lacking.exit shouldBe Main.Exit.Permanent
    said(lacking) shouldBe Seq(
      s"error: ${keyOf(nearly)} is not adopted: it lacks the column _batch_seq, $refusedAs"
    )

    // Under the directory of the quarantines, the columns are those of a quarantine.
    val apart = files.lake.resolve("_quarantine/bronze/of_another_team")
    madeElsewhere(apart, "0d1e2f3a-apart", "run_id", "batch_seq", "raw_record")
    val notOne = maintain("adopt", keyOf(apart))
    notOne.exit shouldBe Main.Exit.Permanent
    said(notOne).loneElement should startWith(
      s"error: ${keyOf(apart)} is not adopted: it lacks the columns source_file, error_type, " +
        "error_detail, quarantined_at, which the engine adds to every row of a quarantine."
    )

    // A table whose log does not say its columns in a way that can be read is not adopted
    // unseen.
    val unread = files.lake.resolve("bronze/unread")
    Files.createDirectories(unread.resolve("_delta_log"))
    foreignCommit(unread, 0L, """{"commitInfo":{"operation":"WRITE"}}""")
    val unseen = maintain("adopt", keyOf(unread))
    unseen.exit shouldBe Main.Exit.Permanent
    said(unseen).loneElement should startWith(
      s"error: ${keyOf(unread)} is not adopted: its columns could not be looked at, since its " +
        "log says its schema in no commit, and has no checkpoint. The engine adds columns of " +
        "its own to every row of a table of a source (_run_id, _batch_seq, _source_id), and a " +
        "table is adopted once it is seen to have them. Nothing was changed"
    )

    // A path with no table is refused as it was: there is nothing to look at.
    val nothing = maintain("adopt", s"file:${files.lake.toRealPath()}/bronze/never_made")
    nothing.exit shouldBe Main.Exit.Permanent
    said(nothing).loneElement should include("there is no table to adopt")
  }

  test("every table that the engine makes of a source is one that it adopts") {
    val orders = files.mergedSource(newSourceId())
    // A record that Bronze sets apart, for its fields, and one that Silver does, for its type.
    drop(orders, "a.csv", "id,amount\n1,10\n2,ten\n3,30,more\n")
    val toBronze = run(orders)
    withClue(toBronze.err)(toBronze.exit shouldBe Main.Exit.Ok)
    val toSilver = command(Map.empty)(arguments(orders) ++ Seq("--layer", "silver"): _*)
    withClue(toSilver.err)(toSilver.exit shouldBe Main.Exit.Ok)

    val path = orders.id.value.replace('.', '/')
    val made = Seq(
      s"bronze/$path" -> "bronze/copied_orders",
      s"silver/$path" -> "silver/copied_orders",
      s"_quarantine/bronze/${orders.id.value}" -> "_quarantine/bronze/copied.orders",
      s"_quarantine/silver/${orders.id.value}" -> "_quarantine/silver/copied.orders"
    )
    made.foreach { case (table, copy) =>
      withClue(s"$table: ") {
        Files.isDirectory(files.lake.resolve(table).resolve("_delta_log")) shouldBe true
        // As a lake that was kept, with a registry that was not: at a path that it does not know.
        val uri = keyOf(copied(files.lake.resolve(table), files.lake.resolve(copy)))
        val adopted = maintain("adopt", uri, reason = "the registry was made anew")
        withClue(adopted.err)(adopted.exit shouldBe Main.Exit.Ok)
        adopted.out should include(s"$uri was adopted at version")
      }
    }

    // The table where a batch keeps its rows is given its columns by each batch: it is
    // adopted whatever it has.
    val staging = files.lake.resolve("_staging/silver/copied.orders")
    madeElsewhere(staging, "0d1e2f3a-staging")
    val adopted = maintain("adopt", keyOf(staging), reason = "the registry was made anew")
    withClue(adopted.err)(adopted.exit shouldBe Main.Exit.Ok)
  }

  test("the registry of a table is reset once it is dropped, and not while it has its log") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    run(orders).exit shouldBe Main.Exit.Ok
    val bronze = bronzeOf(orders)
    val uri = keyOf(bronze)

    val live = maintain("reset", uri, reason = "the table was dropped")
    live.exit shouldBe Main.Exit.Permanent
    said(live).head should include("still has a log")
    loggedOf(uri, "version") shouldBe empty

    LocalSparkSuite.deleteRecursively(bronze)
    val reset = maintain("reset", uri, reason = "the table was dropped")
    withClue(reset.err)(reset.exit shouldBe Main.Exit.Ok)
    reset.out should include(s"The registry of the table at $uri was reset")
    loggedOf(uri, "entries").map(_.take(3)) shouldBe
      Seq(Seq("reset", operator, "the table was dropped"))

    // Nothing is left to reset.
    val nothing = maintain("reset", uri, reason = "the table was dropped")
    nothing.exit shouldBe Main.Exit.Permanent
    said(nothing).head should include("not registered")
  }

  test("collect-temps removes the temporary files that nothing needs, and records each") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    run(orders).exit shouldBe Main.Exit.Ok
    val bronze = bronzeOf(orders)
    val temps = bronze.resolve("_delta_log/.tmp")
    val before = Using.resource(Files.list(temps))(_.iterator.asScala.toVector)
    before should not be empty

    val collected = maintain("collect-temps", keyOf(bronze), reason = "the weekly clean")

    withClue(collected.err)(collected.exit shouldBe Main.Exit.Ok)
    collected.out should include(s"${before.size} temporary files of the table at ")
    collected.out should include("were removed, and 0 kept")
    Using.resource(Files.list(temps))(_.iterator.asScala.toVector) shouldBe empty
    val logged = loggedOf(keyOf(bronze), "temps")
    logged.map(_.take(3)) shouldBe Seq(Seq("collect_temps", operator, "the weekly clean"))
    before.foreach(file => logged.head(3) should include(file.getFileName.toString))
    // The table is read and written as before.
    drop(orders, "b.csv", "id\n2\n")
    run(orders).exit shouldBe Main.Exit.Ok
    assertLedger(orders)
  }

  test("a table that is not in the lake is refused in 4, and nothing is recorded") {
    val outside = Files.createTempDirectory("not-in-the-lake-")
    try {
      val uri = keyOf(outside)
      val refused = maintain("reset", uri)
      refused.exit shouldBe Main.Exit.Permanent
      said(refused).head should include(s"is not in the lake: it is at $uri, and the lake is")
      loggedOf(uri, "version") shouldBe empty
    } finally LocalSparkSuite.deleteRecursively(outside)
  }

  test("a coordination database that cannot be reached ends in 3, and one that refuses in 4") {
    val dropped = files.lake.resolve("bronze/never_there")
    val unreachable = files.profileFile(coordination =
      files.connection(
        CoordinationSchema.CommitPathRole,
        pg.password(CoordinationSchema.CommitPathRole),
        url = "jdbc:postgresql://127.0.0.1:1/ingestion_control",
        connect = "1s"
      )
    )
    val away = maintain("reset", dropped.toUri.toString, profile = unreachable)
    away.exit shouldBe Main.Exit.Transient
    said(away).head should startWith("error: the coordination database, as ingest_maintenance: ")

    val wrong = maintain(
      "reset",
      dropped.toUri.toString,
      environment = Map("MAINTENANCE_PASSWORD" -> "not-its-password")
    )
    wrong.exit shouldBe Main.Exit.Permanent
    said(wrong).head should include("password authentication failed")
    wrong.err should not include "not-its-password"
  }

  test("collect-temps as a role that cannot write the log ends in 4, and removes nothing") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    run(orders).exit shouldBe Main.Exit.Ok
    val bronze = bronzeOf(orders)
    val uri = keyOf(bronze)
    val temps = bronze.resolve("_delta_log/.tmp")
    val before = Using.resource(Files.list(temps))(_.iterator.asScala.toVector.sorted)
    before should not be empty

    // The role of the commit path reads the registry, and may not write the maintenance log.
    val refused = command(
      Map("COMMIT_PASSWORD" -> pg.password(CoordinationSchema.CommitPathRole))
    )(
      "maintain-table",
      "collect-temps",
      "--profile",
      validProfile.toString,
      "--password",
      "env:COMMIT_PASSWORD",
      "--user",
      CoordinationSchema.CommitPathRole,
      "--table",
      uri,
      "--reason",
      "the weekly clean"
    )

    refused.exit shouldBe Main.Exit.Permanent
    said(refused).head should include("cannot write the maintenance log")
    said(refused).head should include("Nothing was removed")
    Using.resource(Files.list(temps))(_.iterator.asScala.toVector.sorted) shouldBe before
    loggedOf(uri, "temps") shouldBe empty
  }

  test("the command acts as the role of maintenance, and the commit path's role cannot") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    run(orders).exit shouldBe Main.Exit.Ok
    val uri = keyOf(bronzeOf(orders))

    val asCommitPath = command(
      Map("COMMIT_PASSWORD" -> pg.password(CoordinationSchema.CommitPathRole))
    )(
      "maintain-table",
      "readopt",
      "--profile",
      validProfile.toString,
      "--password",
      "env:COMMIT_PASSWORD",
      "--user",
      CoordinationSchema.CommitPathRole,
      "--table",
      uri,
      "--reason",
      "not its role"
    )

    asCommitPath.exit shouldBe Main.Exit.Permanent
    said(asCommitPath).head should include("permission denied")
    loggedOf(uri, "version") shouldBe empty
  }

  // ---------------------------------------------------------------------------------------------
  // align-epochs: the leases of a control plane that was made anew over its coordination store
  // (ADR-0036). `EpochAlignmentSpec` has that no writer of before comes back through it.
  // ---------------------------------------------------------------------------------------------

  test(
    "the runs that the store refuses for the epochs of another control plane go on once the " +
      "command that their error names has raised their lease"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val key = LeaseKey.of(orders.id, Layer.Bronze)
    rememberedOfAnother(key, 7)
    val refused = run(orders)
    refused.exit shouldBe Main.Exit.Permanent
    val error = said(refused).mkString("\n")
    error should include(s"has the epoch 7 in force for $key")

    // The command is said whole, with the key: an operator copies it.
    val named = """maintain-table align-epochs --key (\S+) --profile""".r
      .findFirstMatchIn(error)
      .map(_.group(1))
      .getOrElse(fail(s"the error names no command: $error"))
    named shouldBe key.value

    val aligned = alignEpochs(Seq("--key", named), reason = "the control database was restored")

    withClue(aligned.err)(aligned.exit shouldBe Main.Exit.Ok)
    aligned.lines shouldBe Seq(
      s"$key: its lease was at the epoch 1, and is at 7, the one that the coordination store " +
        "has in force. The next run that takes it takes 8.",
      s"The lease that was raised is recorded in the maintenance log, as asked by $operator: " +
        "the control database was restored"
    )
    said(aligned) shouldBe empty
    epochOfTheLease(key) shouldBe Some(7L)
    alignmentsOf(key) shouldBe Seq(
      Seq("align_epochs", operator, "the control database was restored", "7", "1")
    )

    run(orders).exit shouldBe Main.Exit.Ok
    epochOfTheLease(key) shouldBe Some(8L)
    // Asked again, it finds nothing to raise, and records nothing.
    val again = alignEpochs(Seq("--key", named))
    again.exit shouldBe Main.Exit.Ok
    again.lines shouldBe Seq(
      s"$key: its lease is at the epoch 8, and the coordination store has 8 in force. " +
        "Nothing to raise.",
      "No lease was raised, and nothing was changed."
    )
    alignmentsOf(key) should have size 1
    assertLedger(orders)
  }

  test(
    "with --all, every key that the store has an epoch of is aligned, but the one whose " +
      "lease is held: it ends in 3, and again in 0 once that lease has run out"
  ) {
    val (orders, returns) = (fileSource(), fileSource())
    val (key, heldKey) =
      (LeaseKey.of(orders.id, Layer.Bronze), LeaseKey.of(returns.id, Layer.Bronze))
    Seq(orders, returns).foreach(drop(_, "a.csv", "id\n1\n"))
    rememberedOfAnother(key, 4)
    rememberedOfAnother(heldKey, 6)
    val holder = LeasedRun
      .open(database, starting(returns), versionOf(returns), LeaseTiming(2.minutes), TakenAtItsWord)
      .value
    holder.close()

    val some = alignEpochs(Seq("--all"))

    withClue(some.err)(some.exit shouldBe Main.Exit.Transient)
    some.lines should contain(
      s"$key: its lease was at the epoch 0, and is at 4, the one that the coordination store " +
        "has in force. The next run that takes it takes 5."
    )
    some.lines.last shouldBe
      s"The lease that was raised is recorded in the maintenance log, as asked by $operator: " +
      "the control plane was made anew"
    val errors = said(some)
    errors.find(_.contains(heldKey.value)).value should (
      startWith(s"error: $heldKey: its lease is held by the run ${holder.start.id} of ") and
        endWith(", and was left at its epoch. The coordination store has 6 in force.")
    )
    errors.last shouldBe
      "error: 1 lease is held, and a lease that is held is not raised. Run this again once " +
      "the runs that hold them have ended, or their leases have run out."
    (epochOfTheLease(key), epochOfTheLease(heldKey)) shouldBe ((Some(4L), Some(1L)))
    alignmentsOf(heldKey) shouldBe empty

    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        heldKey.value
      )
    } shouldBe 1
    val rest = alignEpochs(Seq("--all"))
    withClue(rest.err)(rest.exit shouldBe Main.Exit.Ok)
    rest.lines should contain(
      s"$heldKey: its lease was at the epoch 1, and is at 6, the one that the coordination " +
        "store has in force. The next run that takes it takes 7."
    )
    rest.lines should contain(
      s"$key: its lease is at the epoch 4, and the coordination store has 4 in force. " +
        "Nothing to raise."
    )
    alignmentsOf(heldKey).map(_.drop(3)) shouldBe Seq(Seq("6", "1"))
    Seq(orders, returns).foreach(run(_).exit shouldBe Main.Exit.Ok)
    (epochOfTheLease(key), epochOfTheLease(heldKey)) shouldBe ((Some(5L), Some(7L)))
  }

  test("a key that the store has no epoch of changes nothing, and says so, in 0") {
    val key = LeaseKey.of(fileSource().id, Layer.Bronze)

    val nothing = alignEpochs(Seq("--key", key.value))

    withClue(nothing.err)(nothing.exit shouldBe Main.Exit.Ok)
    nothing.lines shouldBe Seq(
      s"The coordination store has no epoch in force for $key: no run that takes its lease " +
        "is refused for one. Nothing was changed."
    )
    epochOfTheLease(key) shouldBe None
    alignmentsOf(key) shouldBe empty
  }

  test(
    "align-epochs as a role that may not write the maintenance log raises nothing, and " +
      "ends in 4; with a control plane that cannot be reached, in 3"
  ) {
    val orders = fileSource()
    val key = LeaseKey.of(orders.id, Layer.Bronze)
    rememberedOfAnother(key, 5)

    val unrecorded = command(
      Map("COMMIT_PATH_PASSWORD" -> pg.password(CoordinationSchema.CommitPathRole))
    )(
      "maintain-table",
      "align-epochs",
      "--profile",
      validProfile.toString,
      "--user",
      CoordinationSchema.CommitPathRole,
      "--password",
      "env:COMMIT_PATH_PASSWORD",
      "--key",
      key.value,
      "--reason",
      "as the wrong role"
    )

    unrecorded.exit shouldBe Main.Exit.Permanent
    val errors = said(unrecorded)
    errors.head should (
      startWith(s"error: the coordination database, as ${CoordinationSchema.CommitPathRole}: ") and
        include("permission denied")
    )
    errors.last shouldBe
      "What is said above this of a key was done, and nothing else. Run this again: a lease " +
      "that is at the epoch in force is left as it is."
    unrecorded.out shouldBe empty
    epochOfTheLease(key) shouldBe None
    alignmentsOf(key) shouldBe empty

    val unreachable = files.profileFile(control =
      files.connection(
        "ingest_control",
        pg.password("ingest_control"),
        url = "jdbc:postgresql://127.0.0.1:1/ingestion_control",
        connect = "1s"
      )
    )
    val away = alignEpochs(Seq("--key", key.value), profile = unreachable)
    away.exit shouldBe Main.Exit.Transient
    said(away).head should startWith("error: the control plane (")
    said(away).last shouldBe "Nothing was changed."
    alignmentsOf(key) shouldBe empty
  }
}
