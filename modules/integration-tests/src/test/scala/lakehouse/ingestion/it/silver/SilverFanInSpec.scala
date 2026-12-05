package lakehouse.ingestion.it.silver

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import scala.annotation.tailrec

import io.delta.tables.DeltaTable
import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{EngineColumns, RootUri, Source}
import lakehouse.ingestion.core.control.{BatchStatus, RunRecord, RunStatus}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles}
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Two sources that write one table of Silver at the same time, each in a process of its own
 * (discovery §6.2, the second type of concurrency; §17, P10.11; ADR-0010, ADR-0028 §7): the
 * command `run --layer silver`, twice at once, as an orchestrator that triggers two sources
 * starts it. It is to Silver what `FanInSpec` is to Bronze.
 *
 * Nothing is done to make one process meet the other at a commit, and nothing here depends on
 * which gets there first: a write that another commits under at a moment that a test chooses is
 * `SilverConflictSpec`'s, and a run that dies in the middle of its batch the matrix's. What is
 * asked is what holds however the two interleave: every key of each source has one row in the
 * table, with what the last batch of its source that had it says; the log has a commit for each
 * batch and no other, and each batch records the version that the log has under its name; the
 * rows that a source set apart are in its own quarantine, once; nothing ran but one run of each
 * source in each round; and the ledger of each source, in Bronze and in Silver.
 *
 * '''A round''' is a file left for each source, a run of each into Bronze, and then a run of
 * each into Silver, both started before either is awaited. In the first the table of Silver is
 * not there, and both runs are to make it, each with the rebuild of its rows; in those after it
 * each merges the range of its batch of Bronze. The files are decided by the round alone: three
 * rows more, some of the rows of before written again, and one whose amount is no number, which
 * Silver sets apart.
 *
 * '''The two runs into Silver of a round are to have been running at one time''', by the clock of
 * the control plane, as those of `FanInSpec`: a round whose runs were not is made again, up to
 * three times, and is still held to everything else.
 *
 * In a table partitioned by the source the two never meet. In one partitioned by a key alone
 * their `MERGE`s may: a run that Delta refuses for the commit of the other tries again within
 * the budget of its profile, and ends in 0 as one that met none. How many conflicts each run met
 * is said, and not asked.
 */
final class SilverFanInSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  import SilverFanInSpec._

  // The lake and the landing zone that the suite reads are those that the processes run on.
  private lazy val files = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri = RootUri.parse(files.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = files.landing

  // Each test ends with the ledger of both sources, and none runs into Silver in this JVM.
  override protected def asksTheLedgerItself: Boolean = true

  /** A source of CSV files with a table of Silver, written among those of the deployment. */
  private def source(table: String, partitionBy: String): Source = {
    val id = newSourceId()
    Files.createDirectories(files.directoryOf(id))
    val text =
      s"""id: $id
         |connector: { type: file, path: ${files.directoryOf(id).getFileName}, format: csv }
         |load: { mode: new_files }
         |keys: [id]
         |columns: { amount: { silver: { type: int } } }
         |quality: { max_rejected_ratio: 0.5 }
         |targets:
         |  bronze: { table: bronze/${id.value.replace('.', '/')} }
         |  silver: { table: $table, partition_by: $partitionBy }
         |""".stripMargin
    Files.write(files.sources.resolve(s"$id.yaml"), text.getBytes(UTF_8))
    Source.load(s"$id.yaml", text).value.value
  }

  /** Two sources of one table of Silver, with nothing left for either yet. */
  private def newFanIn(partitionBy: String): FanIn = {
    val table = s"silver/fan_in/${newSourceId().value.split('.').last}"
    val fanIn = FanIn(source(table, partitionBy), source(table, partitionBy), rounds = 0)
    silver(fanIn.shop) shouldBe silver(fanIn.web)
    fanIn
  }

  /** A command of each source, both started before either is awaited: both are to end in 0. */
  private def bothRun(fanIn: FanIn, options: Seq[String]): Unit = {
    val ended = fanIn.sources
      .map { case (of, _) =>
        CommandProcess.start(files.arguments(of) ++ options, files.newLog(), Heap)
      }
      .map(_.await())
    ended.foreach(process => withClue(process.log)(process.exit shouldBe Main.Exit.Ok))
  }

  /** The run that committed a batch of Silver of a source. */
  private def committer(of: Source, seq: Long): RunRecord = {
    val record = batch(of, seq)
    record.status shouldBe BatchStatus.Committed
    runOf(record.committedBy.value)
  }

  /**
   * One round: a file is left for each source, both run into Bronze, and then both run into
   * Silver, at once.
   *
   * @return the two sources with a round more, and whether their two runs into Silver were
   *   running at one time
   */
  private def round(before: FanIn): (FanIn, Boolean) = {
    val after = before.copy(rounds = before.rounds + 1)
    after.sources.foreach { case (of, n) =>
      files.drop(of, s"round-${after.rounds}.csv", csv(delivery(n, after.rounds)))
    }
    bothRun(after, Nil)
    bothRun(after, Seq("--layer", "silver"))

    val one = committer(after.shop, after.rounds.toLong)
    val other = committer(after.web, after.rounds.toLong)
    val runs = Seq(one, other)
    runs.foreach(_.status shouldBe RunStatus.Succeeded)
    val together = one.startedAt.isBefore(other.finishedAt.value) &&
      other.startedAt.isBefore(one.finishedAt.value)
    // Said, and not asked: whether the two met at a commit is not this test's to decide.
    runs.zip(Seq("first", "second")).foreach { case (run, which) =>
      info(
        s"round ${after.rounds}, the $which source: ${run.counts.writeConflicts.value} write " +
          s"conflicts, ${run.counts.commitContention.value} commits that met another" +
          (if (together) "" else "; the two runs were not running at one time")
      )
    }
    (after, together)
  }

  /**
   * A round in which both sources make their table of Silver, with the two runs at one time. A
   * table is made once, so each try is of two sources of their own, and of a table of their own.
   */
  @tailrec
  private def made(partitionBy: String, tries: Int = Tries): FanIn = {
    val (fanIn, together) = round(newFanIn(partitionBy))
    asWritten(fanIn)
    if (together) fanIn
    else if (tries > 1) made(partitionBy, tries - 1)
    else fail(s"in none of $Tries rounds were the two runs that make a table running at one time")
  }

  /** A round more of two sources whose table is there, with the two runs at one time. */
  @tailrec
  private def merged(before: FanIn, tries: Int = Tries): FanIn = {
    val (after, together) = round(before)
    if (together) after
    else if (tries > 1) merged(after, tries - 1)
    else
      fail(
        s"in none of $Tries rounds were the two runs that merge into a table running at one time"
      )
  }

  /** The rows of Silver of a source: its key and its amount, of the rows that are not marked. */
  private def silverOf(of: Source): Seq[(String, Int)] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value && !col(EngineColumns.IsDeleted))
      .select(col("id"), col("amount"))
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getInt(1)))
      .sorted

  private def runsOf(of: Source): Seq[String] = asSuperuser { c =>
    query(
      c,
      "SELECT status FROM control.ingestion_run WHERE source_id = ? AND layer = 'silver' " +
        "ORDER BY started_at",
      of.id.value
    ).map(_.head)
  }

  /** What holds of two sources of one table after their rounds, however their runs interleaved. */
  private def asWritten(fanIn: FanIn): Unit = {
    import fanIn._

    // One row for each key of each source, with what its last batch that had the key says; and
    // no other row.
    sources.foreach { case (of, n) =>
      withClue(s"the source $n, ${of.id}: ")(silverOf(of) shouldBe expected(n, rounds))
    }
    spark.read.format("delta").load(silver(shop).uri).count() shouldBe
      sources.map { case (_, n) => expected(n, rounds).size.toLong }.sum

    // The log has one commit for each batch and no other, and each batch records the version
    // that the log has under its name: a merge that was refused for another left none.
    val batches = for ((of, _) <- sources; seq <- 1L to rounds.toLong) yield of -> batch(of, seq)
    batches.foreach(_._2.status shouldBe BatchStatus.Committed)
    val versions = DeltaTable
      .forPath(spark, silver(shop).uri)
      .history()
      .select("version")
      .collect()
      .map(_.getLong(0))
      .toSet
    versions shouldBe (0L until 2L * rounds).toSet
    batches.map { case (of, record) =>
      record.outputs.value.find(_.table == of.targets.silver.value.table).value.version.value
    }.toSet shouldBe versions

    // The row that each round has with no amount is in the quarantine of its own source, once.
    silverQuarantine(shop) should not be silverQuarantine(web)
    sources.foreach { case (of, _) =>
      spark.read.format("delta").load(silverQuarantine(of).uri).count() shouldBe rounds.toLong
    }

    // And nothing ran into Silver but one run of each source in each round.
    sources.foreach { case (of, _) => runsOf(of) shouldBe Seq.fill(rounds)("SUCCEEDED") }
    sources.foreach { case (of, _) => assertLedger(of) }
  }

  test(
    "two sources, in two processes at once, write one table of Silver partitioned by the " +
      "source: every key of each has its row, once"
  ) {
    // In the first round the table is not there, and both runs are to make it; in those after
    // it, both merge into it.
    val both = merged(merged(made("[_source_id]")))

    both.rounds should be >= 3
    asWritten(both)
  }

  test(
    "two sources, in two processes at once, merge into one table of Silver partitioned by a " +
      "key alone, where their merges may meet: every key of each has its row, once"
  ) {
    val both = merged(merged(made("[id]")))

    both.rounds should be >= 3
    asWritten(both)
  }
}

object SilverFanInSpec {

  /** A heap as the writers of the stress runs have: two processes, beside the JVM of the tests. */
  private val Heap = "512m"

  /** How many times a round is made before the test says that two runs were never at one time. */
  private val Tries = 3

  /** Two sources of one table of Silver, and how many rounds each has had. */
  final private case class FanIn(shop: Source, web: Source, rounds: Int) {

    /** Each source, with the number that its files are made by. */
    def sources: Seq[(Source, Int)] = Seq(shop -> 1, web -> 2)
  }

  /**
   * The rows of the file of a source in a round, each a key and an amount: three keys more, the
   * first key of the round before and the key 11 written again, and a key whose amount is no
   * number. The two sources have the same keys, and each its own amounts.
   */
  def delivery(source: Int, round: Int): Seq[(Int, String)] = {
    def amount(id: Int): String = (source * 100000 + round * 1000 + id).toString
    val added = (1 to 3).map(round * 10 + _)
    val again = if (round == 1) Nil else Seq((round - 1) * 10 + 1, 11).distinct
    (added ++ again).map(id => id -> amount(id)) :+ ((round * 10 + 9) -> "many")
  }

  def csv(rows: Seq[(Int, String)]): String =
    rows.map { case (id, amount) => s"$id,$amount" }.mkString("id,amount\n", "\n", "\n")

  /** What Silver is to have of a source after its rounds: the last amount of each key, sorted. */
  def expected(source: Int, rounds: Int): Seq[(String, Int)] =
    (1 to rounds)
      .flatMap(delivery(source, _))
      .foldLeft(Map.empty[Int, Int]) { case (has, (id, amount)) =>
        amount.toIntOption.fold(has)(number => has.updated(id, number))
      }
      .toSeq
      .map { case (id, amount) => id.toString -> amount }
      .sorted
}
