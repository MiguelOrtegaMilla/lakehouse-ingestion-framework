package lakehouse.ingestion.it.cli

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import scala.jdk.CollectionConverters._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.engine.LogContext
import lakehouse.ingestion.it.control.{ControlPlaneSuite, ReadsTheViews}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CapturedLogs, CommandProcess, DeploymentFiles}
import org.apache.logging.log4j.Level
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.slf4j.MDC

/**
 * What the lines that a command logs are said to be of (discovery §15, P11.6): the source of
 * the command, from when it knows it; and the run, its source, its layer and its batch, while a
 * run is running, on its thread and in the tasks of its jobs; and nothing of a run once it
 * ended. As it is deployed, the log of the command line writes the four in each line, the run
 * and its batch as the views of the control plane have them (`observability.runs`), so that
 * whoever reads the log alone can tell the runs, the sources and the layers apart, and whoever
 * reads both joins them.
 */
final class RunLogContextSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with ControlPlaneSuite
    with ReadsTheViews {

  import RunLogContextSpec._

  private lazy val files = new DeploymentFiles(pg, Files.createTempDirectory("run-log-context-"))
  import files.{arguments, drop}

  override def afterAll(): Unit =
    try files.close()
    finally super.afterAll()

  /** A source of CSV files into Bronze and Silver, and a file of two rows in its landing zone. */
  private def withAFile(): Source = {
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
    val of = Source.load(s"$id.yaml", text).value.value
    drop(of, "a.csv", "id,name\n1,a\n2,b\n")
    of
  }

  /** The runs of a source, in the order they started, each as the view of runs has it. */
  private def runsOf(of: Source): Seq[Run] =
    read(
      "SELECT run_id, layer, batch_seq FROM observability.runs WHERE source_id = ? " +
        "ORDER BY started_at",
      of.id.value
    ).map(row => Run(row(0), row(1), Option(row(2))))

  /** What the lines of a run are said to be of, as the view has the run. */
  private def ofTheRun(of: Source, run: Run): Map[String, String] =
    Map(
      LogContext.Run -> run.id,
      LogContext.Source -> of.id.value,
      LogContext.Layer -> run.layer
    ) ++ run.batch.map(LogContext.Batch -> _)

  test(
    "each line of a run is of its run, its source and its layer, and of its batch from its plan; " +
      "the run after it has its own, and the command, before them, its source alone"
  ) {
    val of = withAFile()
    // Two invocations: a run that commits the batch of the file, and one that finds nothing new.
    val (ran, heard) = CapturedLogs.everything(Level.INFO)(_ => true) {
      Seq.fill(2)(command(Map.empty)(arguments(of): _*))
    }

    ran.foreach(one => withClue(one.err)(one.exit shouldBe Main.Exit.Ok))
    val runs = runsOf(of)
    runs.map(run => (run.layer, run.batch)) shouldBe Seq("bronze" -> Some("1"), "bronze" -> None)
    val lines = heard.kept
    val ofTheEngine = lines.filter(_.logger.startsWith("lakehouse.ingestion."))

    // A line that names a run is of that run, its source and its layer.
    val naming = ofTheEngine.flatMap(line => RunNamed.findFirstMatchIn(line.message).map(line -> _))
    naming.map(_._2.group(1)).toSet shouldBe runs.map(_.id).toSet
    naming.foreach { case (line, named) =>
      withClue(line.message)(
        line.context
          .removed(LogContext.Batch) shouldBe ofTheRun(of, runs.find(_.id == named.group(1)).get)
          .removed(LogContext.Batch)
      )
    }
    // The first from its plan on, with its batch, which it ends with; the second with none.
    val (first, second) = (runs.head, runs(1))
    val ofTheFirst = ofTheEngine.filter(_.context.get(LogContext.Run).contains(first.id))
    val plan = ofTheFirst.indexWhere(_.message.contains(s"the run ${first.id} planned"))
    plan should be >= 0
    all(ofTheFirst.take(plan).map(_.context.get(LogContext.Batch))) shouldBe None
    all(ofTheFirst.drop(plan).map(_.context)) shouldBe ofTheRun(of, first)
    ofTheEngine.filter(_.context.get(LogContext.Run).contains(second.id)) should not be empty
    all(
      ofTheEngine.filter(_.context.get(LogContext.Run).contains(second.id)).map(_.context)
    ) shouldBe
      ofTheRun(of, second)

    // The tasks of the jobs of the first, after its plan, are of it and of its batch, as Spark
    // names the properties of a job.
    val ofItsTasks = lines.filter(_.context.get(Task(LogContext.Run)).contains(first.id))
    ofItsTasks should not be empty
    ofItsTasks.exists(_.context.get(Task(LogContext.Batch)).contains("1")) shouldBe true
    all(ofItsTasks.map(line => line.context(Task(LogContext.Source)))) shouldBe of.id.value
    all(ofItsTasks.map(line => line.context(Task(LogContext.Layer)))) shouldBe "bronze"

    // The command, before its first run, is of its source alone: its pool of the control plane,
    // which it opens on its thread. Spark logs on threads of its own, which are of nothing.
    val beforeTheRuns = lines
      .takeWhile(line => !line.context.contains(LogContext.Run))
      .filter(line =>
        Seq("com.zaxxer.hikari", "lakehouse.ingestion").exists(line.logger.startsWith)
      )
    beforeTheRuns.filter(_.logger.startsWith("com.zaxxer.hikari")) should not be empty
    all(beforeTheRuns.map(_.context)) shouldBe Map(LogContext.Source -> of.id.value)

    // And no line is of a run that is not one of the command's, nor is anything of it left.
    lines.flatMap(_.context.get(LogContext.Run)).toSet shouldBe runs.map(_.id).toSet
    Option(MDC.getCopyOfContextMap).map(_.asScala.toMap).getOrElse(Map.empty) shouldBe Map.empty
  }

  test("a run into Silver is of its layer, and of the batch of Silver that it commits") {
    val of = withAFile()
    command(Map.empty)(arguments(of): _*).exit shouldBe Main.Exit.Ok
    val (ran, logged) = CapturedLogs.under("lakehouse.ingestion", Level.INFO) {
      command(Map.empty)(arguments(of) ++ Seq("--layer", "silver"): _*)
    }

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    val silver = runsOf(of).filter(_.layer == "silver")
    silver.head.batch shouldBe Some("1")
    val ofTheRun = logged.filter(_.context.get(LogContext.Run).contains(silver.head.id))
    ofTheRun should not be empty
    all(ofTheRun.map(_.context(LogContext.Layer))) shouldBe "silver"
    ofTheRun.last.context shouldBe this.ofTheRun(of, silver.head)
  }

  test(
    "as it is deployed, each line of a run has its run, source, layer and batch as the view of " +
      "runs has them"
  ) {
    val of = withAFile()
    val (out, err) = (files.newLog(), files.newLog())

    val ended = CommandProcess
      .start(arguments(of), out, errors = Some(err), classpath = CommandProcess.Deployed)
      .await()

    val logged = CommandProcess.loggedIn(err)
    withClue(logged.takeRight(30).mkString("\n"))(ended.exit shouldBe Main.Exit.Ok)
    val runs = runsOf(of)
    val committed = runs.find(_.batch.nonEmpty).get
    val ofTheRuns = logged.filter(_.context.contains(LogContext.Run))
    ofTheRuns.map(_.context(LogContext.Run)).toSet shouldBe runs.map(_.id).toSet
    ofTheRuns.foreach { line =>
      val run = runs.find(_.id == line.context(LogContext.Run)).get
      line.context.removed(LogContext.Batch) shouldBe ofTheRun(of, run).removed(LogContext.Batch)
    }
    // What the run that committed the batch logged of its plan, with the batch.
    ofTheRuns
      .filter(_.message.contains(s"the run ${committed.id} planned"))
      .map(_.context) shouldBe Seq(ofTheRun(of, committed))
    // The lines of the command before its runs, on its thread, are of its source alone.
    val beforeTheRuns =
      logged.takeWhile(!_.context.contains(LogContext.Run)).filter(_.thread == "main")
    beforeTheRuns should not be empty
    beforeTheRuns.map(_.context).toSet shouldBe Set(Map(LogContext.Source -> of.id.value))
  }
}

object RunLogContextSpec {

  /**
   * A run as the view of runs has it.
   *
   * @param batch the batch that it committed, or planned and did not commit
   */
  final private case class Run(id: String, layer: String, batch: Option[String])

  /** How an engine's message names a run. */
  private val RunNamed =
    """the run ([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})""".r

  /** What Spark names a field of the context of a task by. */
  private def Task(field: String): String = LogContext.OfSparkTasks + field

}
