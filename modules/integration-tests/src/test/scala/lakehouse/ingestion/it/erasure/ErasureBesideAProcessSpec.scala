package lakehouse.ingestion.it.erasure

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import scala.concurrent.duration._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{ConfigVersion, Profile, RootUri, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.ErasurePoint
import lakehouse.ingestion.engine.control.Leases
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles, HeldMain}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `erase` beside the runs of its source, each in a process of its own (ADR-0035;
 * discovery §17, P12.4 g): the leases of an erasure between processes, which have nothing in
 * common but the control plane and the tables. `ErasureSpec` has the same in one JVM, with
 * every sequence that writes the tables of an erasure.
 *
 * '''What is at stake.''' A row of the person that a run has read and not committed is in no
 * table for an erasure to delete: an erasure that passed beside that run would leave it in
 * the lake, with nobody to ask for it again. So an erasure deletes nothing while a run of its
 * source holds its lease, nor while Silver has not read what Bronze has; and no run of the
 * source writes anything while an erasure holds its leases.
 *
 * The run is held once its write has shaped its rows, by the launcher of the tests, until its
 * standard input is closed; and the erasure, at a point of its own, until it is killed. No test
 * waits for either to be slow.
 */
final class ErasureBesideAProcessSpec extends AnyFunSuite with Matchers with ErasureSuite {

  import ErasureBesideAProcessSpec._

  // Up to six processes, each the start of a JVM and of Spark.
  override protected def cellTimeLimit: FiniteDuration = 10.minutes

  // The lake that the suite reads and writes is the one of the processes.
  private lazy val deployment = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri =
    RootUri.parse(deployment.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = deployment.landing

  private lazy val ofTheDeployment: Profile = Profile
    .load("profile.yaml", new String(Files.readAllBytes(deployment.validProfile), UTF_8))
    .value
    .value

  // The runs of this JVM that make the tables ready are of the configuration of its deployment.
  override protected def versionOf(source: Source): ConfigVersion =
    ConfigVersion.of(ofTheDeployment, source)

  private lazy val keysOfAnna: Path =
    Files.write(Files.createTempFile(workDir, "keys-", ".csv"), s"id\n$Anna\n".getBytes(UTF_8))

  /** The command line of an erasure of Anna from a source of the deployment. */
  private def erasing(ours: Source): Seq[String] =
    ("erase" +: deployment.arguments(ours).tail) ++
      Seq("--keys-file", keysOfAnna.toString, "--reason", "the request 2026-118")

  /** A command of the deployment, in a process of its own, to its end. */
  private def ran(command: Seq[String]): CommandProcess.Ended =
    CommandProcess.start(command, deployment.newLog(), Heap).await(3.minutes)

  private def heldBy(main: Seq[String], command: Seq[String]): CommandProcess =
    CommandProcess.start(
      main ++ Seq("--") ++ command,
      deployment.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )

  /** The runs that hold a lease of a source or of one of its tables. */
  private def holdersOf(ours: Source): Seq[RunId] =
    leasesOf(ours).flatMap(key => database.run(Leases.find(_, key)).flatMap(_.holder)).map(_.run)

  test(
    "erase, in a process of its own, deletes nothing while a run of its source in another " +
      "process is in flight, and ends in 2; nor while Silver has not read what that run " +
      "wrote, and ends in 3; and then deletes the rows of the key, those of that run among them"
  ) {
    val ours = withThreePeople(deployment.mergedSource(newSourceId()))
    val before = peopleIn(ours)

    // A run of the source, in a process of its own, held with the rows of its batch shaped and
    // nothing of them written: one of them is of the person.
    deployment.drop(ours, "a3.csv", s"id,amount\n$Anna,12\n$Dan,40\n"): Unit
    val run = heldBy(Seq("--hold-after-shape"), deployment.arguments(ours))
    val writer =
      try {
        run.awaitPrinted(s"${HeldMain.heldAfterShape} ${batchId(ours, 3)}", HoldWithin)
        val writer = holderOf(ours).value
        runOf(writer).status shouldBe RunStatus.Running

        val back = ran(erasing(ours))

        // It deleted nothing, says the run, and ends as what was skipped for a lease.
        withClue(back.log)(back.exit shouldBe Main.Exit.SkippedLocked)
        back.log should (include(s"the run $writer holds the lease of the source") and
          include("Nothing was deleted; ask again once that run has ended."))
        peopleIn(ours) shouldBe before
        holdersOf(ours) shouldBe Seq(writer)
        writer
      } finally run.letGo()

    // The run goes on, and commits its batch into Bronze: a row more of the person.
    val ended = run.await()
    withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
    runOf(writer).status shouldBe RunStatus.Succeeded
    rowsIn(bronze(ours)).map(_._1).count(_ == Anna) shouldBe 4

    // Silver has not read it: an erasure now would leave Silver to read the row afterwards.
    val behind = ran(erasing(ours))
    withClue(behind.log)(behind.exit shouldBe Main.Exit.Transient)
    behind.log should (include(s"the sequence of Silver of ${ours.id} is behind Bronze") and
      include(s"run --source ${ours.id} --layer silver"))
    rowsIn(bronze(ours)).map(_._1).count(_ == Anna) shouldBe 4
    holdersOf(ours) shouldBe empty

    val silver = ran(deployment.arguments(ours) ++ Seq("--layer", "silver"))
    withClue(silver.log)(silver.exit shouldBe Main.Exit.Ok)

    // With nothing in flight and Silver at Bronze, it deletes every row of the key.
    val done = ran(erasing(ours))
    withClue(done.log)(done.exit shouldBe Main.Exit.Ok)
    done.log should (include(s"erased 1 key of ${ours.id}") and not include Anna)
    peopleIn(ours) shouldBe Seq(Seq(Bob, Carl, Dan), Seq(Bob, Carl, Carl, Dan), Seq(Carl))
    holdersOf(ours) shouldBe empty
  }

  test(
    "run, in a process of its own, writes nothing while an erasure of its source in another " +
      "process holds its leases, into Bronze or into Silver, and ends in 2; once the erasure " +
      "is gone it takes its file"
  ) {
    val ours = withThreePeople(deployment.mergedSource(newSourceId()))
    val before = peopleIn(ours)

    // An erasure, in a process of its own, held with every lease that it deletes under and
    // nothing deleted.
    val erasure = heldBy(Seq("--hold-erasure", ErasurePoint.BeforeItsDeletes.name), erasing(ours))
    erasure.awaitPrinted(HeldMain.heldAt(ErasurePoint.BeforeItsDeletes), HoldWithin)
    val eraser = holderOf(ours).value
    runOf(eraser).start.kind shouldBe RunKind.Erase
    holdersOf(ours) shouldBe Seq.fill(5)(eraser)

    // A file of the source that came meanwhile, with a row of the person.
    deployment.drop(ours, "a3.csv", s"id,amount\n$Anna,12\n$Dan,40\n"): Unit
    val intoBronze = ran(deployment.arguments(ours))
    withClue(intoBronze.log)(intoBronze.exit shouldBe Main.Exit.SkippedLocked)
    intoBronze.log should include(s"an erasure, the run $eraser, holds the lease of")
    val intoSilver = ran(deployment.arguments(ours) ++ Seq("--layer", "silver"))
    withClue(intoSilver.log)(intoSilver.exit shouldBe Main.Exit.SkippedLocked)
    intoSilver.log should include(s"an erasure, the run $eraser, holds the lease of")
    peopleIn(ours) shouldBe before

    // The erasure is killed, and what it held runs out: the source takes its file.
    erasure.signal("KILL")
    erasure.await(30.seconds).exit shouldBe KilledBySignal
    deadErasureOf(ours) shouldBe eraser
    val taken = ran(deployment.arguments(ours))
    withClue(taken.log)(taken.exit shouldBe Main.Exit.Ok)
    rowsIn(bronze(ours)).map(_._1).count(_ == Anna) shouldBe 4
    runOf(eraser).status shouldBe RunStatus.Abandoned
  }
}

object ErasureBesideAProcessSpec {

  /** A heap for each of the processes, beside the JVM of the tests. */
  private val Heap = "768m"

  /** How long a process is given to reach its point: the start of a JVM, and of Spark. */
  private val HoldWithin = 3.minutes

  /** What a process that `kill -9` ended is seen to have ended in. */
  private val KilledBySignal = 137
}
