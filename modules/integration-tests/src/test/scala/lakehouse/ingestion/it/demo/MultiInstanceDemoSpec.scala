package lakehouse.ingestion.it.demo

import java.math.{BigDecimal => JavaDecimal}
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.sql.Timestamp
import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneOffset}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using
import scala.util.control.NonFatal

import lakehouse.ingestion.core.config.{EngineColumns, Profile, RootUri, Source}
import lakehouse.ingestion.it.demo.DemoLauncher.MemorySampler
import lakehouse.ingestion.it.demo.DemoReport.{Ran, Verdict, Wrong}
import lakehouse.ingestion.it.demo.MultiInstanceVerifier.{Facts, Shown}
import lakehouse.ingestion.it.ingestion.GeneratedDeliveries
import lakehouse.ingestion.it.silver.SilverRunsSuite
import lakehouse.ingestion.it.stress.StressReport.Setting
import lakehouse.ingestion.it.support.FileGenerator._
import lakehouse.ingestion.it.support.{DemoTest, DeploymentFiles}
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The demo of several processes of the engine (discovery §17, P11.9): two sources of files, one
 * of CSV and one of JSON, which write one table of Bronze and one of Silver between them
 * (`DemoDeployment`); and three processes at one time, each a role of its own (`DemoLauncher`):
 * each source runs into Bronze and then into Silver, and the third compacts the table of Bronze
 * and then that of Silver, again and again, until the sources have ended. Then each source is
 * drained, where it has to be.
 *
 * Nothing makes one process meet another at any moment, and nothing here depends on whether
 * they did: what is asked holds however they interleaved.
 *
 *  - '''The verifier of the demo''' (`MultiInstanceVerifier`), on the lake, the registry, the
 *    control plane and the log of each process, finds nothing wrong.
 *  - '''The ledger''' of each sequence of each source holds.
 *  - '''What the generator says''' is in Bronze and in Silver: each record that parses, in
 *    Bronze once for each file that has it and in Silver once, typed, the last of its key, and
 *    each that does not, in the quarantine of its source.
 *
 * '''At its least''', as every build runs it, it is a delivery of each source and a round of
 * each role, and what it showed (`MultiInstanceVerifier.shown`) is said, and not asked: in a
 * round this short whether two processes were at a table at one time is chance.
 *
 * '''Whole''' (`DemoTest`, `scripts/demo-engine.sh`), deliveries keep coming, of new records and,
 * between them, small ones that change records of earlier ones (`changingOf`), and each role
 * runs until the demo has shown all it is to show (`askedOf`), as the control plane says it
 * while it runs, or until its time is up. Meanwhile a process of any role is killed with -9 now
 * and then, and started again at once, as the seed has it (`killsOf`): the same seed leaves the
 * same deliveries and kills the same processes as long after their start. A demo with nothing
 * wrong that did not show it all is inconclusive, and the test is cancelled, not failed. Its
 * report, with whom it killed, when and what each was doing, and what each process wrote, is in
 * `target/demo/<run>/` (`DemoReport`).
 *
 * How much memory the processes took is said as well, with the least that the machine had.
 */
final class MultiInstanceDemoSpec
    extends AnyFunSuite
    with Matchers
    with SilverRunsSuite
    with GeneratedDeliveries {

  import MultiInstanceDemoSpec._

  // The lake and the landing zone that the suite reads are those that the processes run on.
  private lazy val files = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri = RootUri.parse(files.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = files.landing

  // The ledger of each source is asked by the test, once its processes have ended.
  override protected def asksTheLedgerItself: Boolean = true

  /** The columns of a record of the generator, as Bronze has them: each a text. */
  private val BronzeColumns = Seq("id", Region, "customer", "amount", "placed_at", "note")

  /** A row of Silver: its key, and its values, typed. */
  private type Kept = (
      String,
      String,
      Option[String],
      Option[BigDecimal],
      Option[Instant],
      Option[String],
      Option[String]
  )

  /**
   * What Silver is to have of a source: one row for each key of a record that parses, with the
   * values of its last record. Deliveries are left in order, the files of each by their names,
   * which is how Silver orders the records of one key in one batch: by the file of each.
   */
  private def expectedIn(deliveries: Seq[Delivery]): Vector[Kept] =
    deliveries
      .flatMap(_.files)
      .flatMap(_.records)
      .groupBy(record => (record("id"), record(Region)))
      .values
      .map { records =>
        val record = records.last
        (
          record("id"),
          record(Region),
          record.get("customer"),
          record.get("amount").map(BigDecimal(_)),
          record.get("placed_at").map(Instant.parse),
          record.get("note"),
          record.get(Added)
        )
      }
      .toVector
      .sortBy(kept => (kept._1, kept._2))

  private def silverOf(of: Source): Vector[Kept] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value && !col(EngineColumns.IsDeleted))
      .select("id", Region, "customer", "amount", "placed_at", "note", Added)
      .collect()
      .toVector
      .map { row =>
        (
          row.getString(0),
          row.getString(1),
          Option(row.getString(2)),
          Option(row.getAs[JavaDecimal](3)).map(BigDecimal(_)),
          Option(row.getAs[Timestamp](4)).map(_.toInstant),
          Option(row.getString(5)),
          Option(row.getString(6))
        )
      }
      .sortBy(kept => (kept._1, kept._2))

  /** How what a table has differs from what it is to have, as many times each. */
  private def differences[T](where: String, found: Seq[T], wanted: Seq[T]): Seq[Wrong] = {
    val missing = wanted.diff(found)
    val more = found.diff(wanted)
    def first(rows: Seq[T]) = rows.take(3).mkString("; ")
    Seq(
      Option.when(missing.nonEmpty)(
        Wrong(
          where,
          s"${missing.size} of the ${wanted.size} rows that it is to have are not there, " +
            s"the first: ${first(missing)}"
        )
      ),
      Option.when(more.nonEmpty)(
        Wrong(where, s"${more.size} rows that it is not to have, the first: ${first(more)}")
      )
    ).flatten
  }

  /** What the processes of a demo left, once each has ended, and what is wrong with it. */
  private def checked(demo: DemoDeployment, launcher: DemoLauncher): (Facts, Seq[Wrong]) = {
    val facts = asSuperuser(
      MultiInstanceFacts.read(spark, lakeRoot, demo.sources, _, launcher.invocations, whole = true)
    )
    val wrong =
      launcher.launcherProblems.map(Wrong("The launcher", _)) ++
        MultiInstanceVerifier.check(facts).map(found => Wrong("The verifier", found.toString)) ++
        demo.sources.flatMap { of =>
          val left = launcher.deliveries(of)
          ledgerViolations(of).map(found => Wrong(s"The ledger of `${of.id}`", found.toString)) ++
            differences(
              s"Bronze of `${of.id}`",
              written(of, BronzeColumns),
              expected(BronzeColumns, left: _*)
            ) ++
            differences(
              s"The quarantine of Bronze of `${of.id}`",
              quarantinedOf(of).map { case (_, file, text) => (file, text) },
              left.flatMap(_.files).flatMap(file => file.corrupt.map(file.name -> _))
            ) ++
            differences(s"Silver of `${of.id}`", silverOf(of), expectedIn(left))
        }
    (facts, wrong)
  }

  private def newDemo(compaction: Option[String] = None): DemoDeployment =
    new DemoDeployment(
      files,
      (newSourceId(), newSourceId()),
      tables = newSourceId().value.split('.').last,
      compaction
    )

  test(
    "two sources of one table of Bronze and one of Silver, and a compactor, in three processes " +
      "at one time: the demo is as the verifier, the ledger and the generator say"
  ) {
    val demo = newDemo()
    val journal = Files.createDirectories(workDir.resolve("journal"))
    val launcher = new DemoLauncher(demo, journal, Heap, within = 3.minutes)
    val deliveries = Map(
      demo.shop.id -> Seq(deliver(91, Format.Csv, CsvMix, regions = demo.Regions)),
      demo.web.id -> Seq(deliver(92, Format.Json, JsonMix, regions = demo.Regions))
    )

    val memory = new MemorySampler().start()
    launcher.start(deliveries, every = Duration.Zero, rounds = Some(1))
    launcher.awaitRoles()
    launcher.stopAndDrain()
    memory.stop().foreach(took => info(took.toString))

    launcher.invocations.foreach { invocation =>
      info(
        s"${invocation.role}: the process ${invocation.pid} ended ${invocation.ending}, " +
          s"in ${java.time.Duration.between(invocation.launched, invocation.ended).toMillis} ms"
      )
    }
    val (facts, wrong) = checked(demo, launcher)
    withClue(wrong.mkString("what is wrong with the demo:\n  ", "\n  ", "\n")) {
      wrong shouldBe empty
    }
    // What the reader read is not nothing: both tables, each with commits of both sources.
    facts.tables.map(_.name) should contain allOf (demo.bronzeTable, demo.silverTable)
    facts.runs.map(_.source).toSet shouldBe demo.sources.map(_.id).toSet
    demo.sources.foreach(of => launcher.deliveries(of) should have size 1)
    // And what the demo is of, held and not only said (P11.10 c): each table was written by
    // runs of both sources, each in a process of its own, with commits of data that the log
    // has; a compaction of each was run; and the three processes were alive at one time. What
    // they did to each other at that time is of the machine, and is said below.
    val sourceOf = facts.runs.map(run => run.id -> run).toMap
    Seq(demo.bronzeTable, demo.silverTable).foreach { name =>
      val table = facts.tables.find(_.name == name).value
      val wrote = table.commits.filter(_.changesData).flatMap(_.run).flatMap(sourceOf.get)
      withClue(s"the sources whose runs wrote to $name: ") {
        wrote.map(_.source).toSet shouldBe demo.sources.map(_.id).toSet
      }
      withClue(s"the processes that wrote to $name: ") {
        wrote.map(_.instance).toSet.size should be >= 2
      }
      withClue(s"the compactions of $name: ") {
        facts.runs.flatMap(_.compaction).map(_.table) should contain(name)
      }
    }
    val atOneTime = launcher.invocations.map { one =>
      launcher.invocations.count { other =>
        !other.launched.isAfter(one.launched) && other.ended.isAfter(one.launched)
      }
    }.max
    withClue("the processes that were alive at one time, at the most: ") {
      atOneTime should be >= 3
    }

    // Said, and not asked.
    val compactions = facts.runs.flatMap(_.compaction)
    info(
      s"${compactions.size} compactions, ${compactions.count(_.said.nonEmpty)} of which " +
        "committed"
    )
    MultiInstanceVerifier.shown(facts).toSeq.sortBy(_._1.toString).foreach { case (what, times) =>
      info(s"shown: $what, $times times")
    }
  }

  test(
    "the demo whole: deliveries that keep coming, and the three processes again and again until " +
      "the demo has shown all it is to show, as the verifier, the ledger and the generator say",
    DemoTest
  ) {
    val seed = sys.env.get(SeedVariable).flatMap(_.toLongOption).getOrElse(System.nanoTime())
    val cap = sys.env.get(MinutesVariable).flatMap(_.toIntOption).filter(_ > 0).getOrElse(30)
    val started = Instant.now()
    val home = Files.createDirectories(
      DemoHome.resolve(s"${Stamp.format(started)}-seed-$seed")
    )
    val demo = newDemo()
    val kills = killsOf(seed)
    val launcher = new DemoLauncher(
      demo,
      Files.createDirectories(home.resolve("processes")),
      Heap,
      within = WholeWithin
    )
    val settings = Seq(
      Setting(
        "seed",
        seed.toString,
        s"of the deliveries and of the kills, `$SeedVariable`: the same seed leaves the same " +
          "deliveries and kills the same processes; what the processes do at one time is not of it"
      ),
      Setting("time", s"$cap minutes at most", s"until it has shown all, `$MinutesVariable`"),
      Setting("heap of each process", Heap),
      Setting(
        "compaction",
        s"the defaults: `attempts_without_lease` ${Compacting.attemptsWithoutLease}, " +
          s"`lease_wait` ${Compacting.leaseWait.toMinutes} minutes, `lease_hold` " +
          s"${Compacting.leaseHold.toMinutes} minutes",
        "as a deployment has them: nothing is set to make a compaction lose, or pause the sources"
      ),
      Setting("retries of a run", "1 minute", "longer than two writers of one table meet for"),
      Setting(
        "kills",
        s"one in ${kills.oneIn} processes of each role, with -9, ${kills.from.toSeconds} to " +
          s"${kills.to.toSeconds} s after it was started; each started again at once",
        "as a machine or a scheduler kills a job, at any point of it"
      )
    )
    val load = Seq(
      Setting(
        "deliveries",
        s"one of each source every ${Every.toSeconds} s, up to $MaxDeliveries",
        "many of new records, and between two of them a small one that changes records of an " +
          "earlier one, as orders come in and a few earlier ones change"
      ),
      Setting("a delivery of CSV", said(WholeCsvMix)),
      Setting("a delivery of JSON", said(WholeJsonMix)),
      Setting("a delivery that changes records", said(ChangingMix), changingSaid)
    )

    // The processes are stopped once, and only where they were started.
    var launched = false
    var stopped = false
    def stop(): Unit = if (launched && !stopped) {
      stopped = true
      launcher.stopAndDrain()
    }
    try {
      def deliveriesOf(seed: Long, format: Format, mix: Mix): Seq[Delivery] =
        LazyList.range(1, MaxDeliveries + 1).map { number =>
          val changing = changingOf(number)
          deliver(
            seed,
            format,
            if (changing.isEmpty) mix else ChangingMix,
            number,
            regions = demo.Regions,
            changing = changing
          )
        }
      val deliveries = Map(
        demo.shop.id -> deliveriesOf(seed, Format.Csv, WholeCsvMix),
        demo.web.id -> deliveriesOf(seed + 1, Format.Json, WholeJsonMix)
      )
      val asked = askedOf(demo)
      val writers = MultiInstanceFacts.writersOf(demo.sources)
      def soFar(): Map[Shown, Int] =
        MultiInstanceVerifier.shownSoFar(
          writers,
          asSuperuser(MultiInstanceFacts.runsOf(_, demo.sources.map(_.id)))
        )

      val memory = new MemorySampler().start()
      launcher.start(
        deliveries,
        every = Every,
        rounds = None,
        quarantines = true,
        kills = Some(kills)
      )
      launched = true
      val deadline = cap.minutes.fromNow
      var seen = soFar()
      while (
        asked.exists(!seen.contains(_)) && deadline.hasTimeLeft() &&
        launcher.launcherProblems.isEmpty
      ) {
        Thread.sleep(Poll.toMillis)
        seen = soFar()
      }
      val why =
        if (launcher.launcherProblems.nonEmpty) "the launcher went wrong"
        else if (asked.forall(seen.contains)) "it had shown all"
        else s"its $cap minutes were up"
      info(s"stopped: $why")
      stop()
      val took = memory.stop()

      val (facts, wrong) = checked(demo, launcher)
      keepTheLogs(demo, home)
      val ran = Ran(
        started,
        Instant.now(),
        settings,
        load,
        why,
        asked,
        saidOf(demo),
        coveredOf(demo),
        MultiInstanceVerifier.shown(facts),
        wrong,
        facts,
        took,
        demo.sources.map(of => of.id.value -> launcher.deliveries(of).size),
        Some(kills),
        launcher.kills
      )
      val report = DemoReport.write(home, ran)
      info(s"the report: $report")
      ran.verdict match {
        case Verdict.Correct => ()
        case Verdict.Incorrect =>
          fail(wrong.mkString(s"the demo is incorrect ($report):\n  ", "\n  ", "\n"))
        case Verdict.Inconclusive =>
          cancel(
            s"the demo is inconclusive ($report): nothing is wrong, but it did not show " +
              ran.notShown.mkString(", ")
          )
      }
    } catch {
      case NonFatal(failure) if !Files.exists(home.resolve("report.md")) =>
        scala.util.Try(stop()): Unit
        DemoReport.writeUnfinished(
          home,
          started,
          settings ++ load,
          MultiInstanceFacts.why(failure)
        )
        throw failure
    }
  }

  /** The commits of each table of the demo, as its log has them, beside its report. */
  private def keepTheLogs(demo: DemoDeployment, home: Path): Unit =
    Seq(demo.bronzeTable, demo.silverTable).foreach { name =>
      val log = files.lake.resolve(name).resolve("_delta_log")
      val kept = Files.createDirectories(home.resolve("tables").resolve(name))
      Using.resource(Files.list(log)) { all =>
        all.iterator.asScala
          .filter(_.getFileName.toString.endsWith(".json"))
          .foreach { file =>
            Files.copy(file, kept.resolve(file.getFileName), StandardCopyOption.REPLACE_EXISTING)
          }
      }
    }
}

object MultiInstanceDemoSpec {

  /** The heap of each process: three of them, beside the JVM of the tests. */
  val Heap = "512m"

  /**
   * A delivery of each source with a file of each kind that the generator makes: a column more
   * and one less, records that cannot be parsed, an empty file and one sent twice; of JSON, an
   * amount that is a text as well. Fewer records are set apart than the threshold of a source.
   */
  val CsvMix: Mix = Mix(files = 3, added = 1, missing = 1, corrupt = 2, empty = 1, repeated = 1)
  val JsonMix: Mix = CsvMix.copy(retyped = 1)

  // -----------------------------------------------------------------------------------------------
  // The demo whole
  // -----------------------------------------------------------------------------------------------

  /** The environment variables of the demo whole: the seed of its deliveries, its time. */
  val SeedVariable = "DEMO_SEED"
  val MinutesVariable = "DEMO_MINUTES"

  /** Where each run of the demo whole is kept: `target/demo/<run>/`. */
  val DemoHome: Path =
    Paths.get(sys.props.getOrElse("repo.root", ".")).resolve("target").resolve("demo")

  val Stamp: DateTimeFormatter =
    DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)

  /**
   * What the demo whole is to show, and runs until it has: the runs of its two sources at one
   * time on each table, and a compaction of each that committed while a writer of it ran.
   */
  def askedOf(demo: DemoDeployment): Seq[Shown] = Seq(
    Shown.TwoSourcesAtOnce(demo.bronzeTable),
    Shown.TwoSourcesAtOnce(demo.silverTable),
    Shown.CompactedBesideAWriter(demo.bronzeTable),
    Shown.CompactedBesideAWriter(demo.silverTable)
  )

  /**
   * What the demo whole says how often it showed, and does not ask: a compaction of Silver that
   * lost to a writer and took the leases of its writers, and a run of a writer skipped for it.
   * Only a compaction of Silver loses to a writer, whose `MERGE` takes a file away from it: an
   * append of Bronze takes none (`DeltaOptimizeContractSpec`), and Bronze is compacted with no
   * lease. A run is skipped where it asks for its lease in the moments that the compaction
   * holds it, which is chance.
   */
  def saidOf(demo: DemoDeployment): Seq[Shown] = Seq(
    Shown.CompactedUnderLeases(demo.silverTable),
    Shown.SkippedForACompaction(demo.silverTable)
  )

  /**
   * The test that shows each thing at a moment that it chooses, where the demo shows what came
   * of the processes as they ran: what the demo did not show in a run is that test's.
   */
  def coveredOf(demo: DemoDeployment): Map[Shown, String] = Map(
    Shown.TwoSourcesAtOnce(demo.bronzeTable) -> "`FanInSpec`",
    Shown.TwoSourcesAtOnce(demo.silverTable) -> "`SilverFanInSpec`",
    Shown.CompactedBesideAWriter(demo.bronzeTable) -> "`CompactionSpec`",
    Shown.CompactedBesideAWriter(demo.silverTable) -> "`CompactionSpec`",
    Shown.CompactedUnderLeases(demo.silverTable) -> "`CompactionUnderLeasesSpec`",
    Shown.SkippedForACompaction(demo.silverTable) -> "`CompactionUnderLeasesSpec`"
  )

  /** Deliveries: one of each source this often, as many as the generator numbers. */
  val Every: FiniteDuration = 20.seconds
  val MaxDeliveries = 99

  /**
   * The delivery whose records a delivery changes, by its number, for one that changes some: each
   * of an even number, of the delivery nine before it, or the first, so that its records are in
   * Silver by then, and are not changed in the batch that brings them.
   */
  def changingOf(number: Int): Option[Int] =
    Option.when(number % 2 == 0)(if (number <= 10) 1 else number - 9)

  val changingSaid: String =
    "each delivery of an even number, of the records of the delivery nine before it (of the " +
      "first, for the first five), which are in Silver by then"

  /**
   * The processes that the demo whole kills, of its seed: one in five of each role, as many of
   * a source as of the compactor, from the start of its JVM to well into a run, and later than
   * many end. A process that is killed holds its leases until their time to live is past, and its
   * source skips its runs meanwhile: more often would keep the sources from meeting.
   */
  def killsOf(seed: Long): KillPlan =
    KillPlan(seed, oneIn = 5, from = 3.seconds, to = 60.seconds)

  /** How often what the demo has shown so far is read of the control plane. */
  val Poll: FiniteDuration = 15.seconds

  /** A mix of the generator, as a person reads it. */
  def said(mix: Mix): String =
    s"${mix.files} files, ${mix.added} with a column more, ${mix.missing} with one less, " +
      s"${mix.retyped} with the amount as a text, ${mix.empty} empty and ${mix.repeated} sent " +
      s"twice, with up to ${mix.records} records each; ${mix.corrupt} records that cannot be parsed"

  val WholeCsvMix: Mix = CsvMix.copy(records = 50)
  val WholeJsonMix: Mix = JsonMix.copy(records = 50)

  /** A delivery that changes a few records: a file of up to six, the first of their delivery. */
  val ChangingMix: Mix = Mix(files = 1, records = 6)

  /** What the profile of the demo says of a compaction: nothing, so the defaults. */
  val Compacting: Profile.Compaction = Profile.Compaction.Default

  /**
   * How long a process of the demo whole may take before it is killed, as gone wrong: longer
   * than a compaction may wait for the leases of its writers and hold them.
   */
  val WholeWithin: FiniteDuration = Compacting.leaseWait + Compacting.leaseHold + 5.minutes
}
