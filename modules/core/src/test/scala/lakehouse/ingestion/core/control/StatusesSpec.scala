package lakehouse.ingestion.core.control

import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** How a run and a batch stand, and what each may come to (ADR-0005, ADR-0006). */
final class StatusesSpec extends AnyFunSuite with Matchers with EitherValues {

  import RunStatus._

  test("the statuses of a run have the names of the contract") {
    // They are in a column of the audit trail and in every query on it: pinned by their text.
    RunStatus.All.map(_.name) shouldBe
      Seq("RUNNING", "SUCCEEDED", "FAILED", "SKIPPED_LOCKED", "ABANDONED")
    RunStatus.All.foreach(status => RunStatus.parse(status.name).value shouldBe status)
    RunStatus.parse("Running").left.value shouldBe
      "must be one of RUNNING, SUCCEEDED, FAILED, SKIPPED_LOCKED, ABANDONED"
    RunStatus.parse("FENCED").isLeft shouldBe true
  }

  test("a run is born running, or skipped because the lease is taken") {
    RunStatus.AtBirth shouldBe Set(Running, SkippedLocked)
    Running.ended shouldBe false
    RunStatus.All.filter(_.ended) shouldBe Seq(Succeeded, Failed, SkippedLocked, Abandoned)
  }

  test("a run that is running succeeds, fails or is abandoned, and nothing else changes") {
    val allowed = for {
      from <- RunStatus.All
      to <- RunStatus.All
      if RunStatus.mayBecome(from, to)
    } yield from -> to

    allowed shouldBe Seq(Running -> Succeeded, Running -> Failed, Running -> Abandoned)
  }

  test("what ended stays as it ended: a zombie that reports late changes nothing") {
    RunStatus.All.filter(_.ended).foreach { ended =>
      RunStatus.All
        .foreach(to => withClue(s"$ended -> $to")(RunStatus.mayBecome(ended, to) shouldBe false))
    }
    // The run that was taken over is told so by its row, whatever it says afterwards.
    RunStatus.mayBecome(Abandoned, Failed) shouldBe false
    RunStatus.mayBecome(Abandoned, Succeeded) shouldBe false
    // And a run that was skipped never ran.
    RunStatus.mayBecome(SkippedLocked, Running) shouldBe false
    RunStatus.mayBecome(Running, SkippedLocked) shouldBe false
    RunStatus.mayBecome(Running, Running) shouldBe false
  }

  test("a run is of a kind: a regular run, or what an operator does to a source") {
    RunKind.All.map(_.name) shouldBe Seq(
      "regular",
      "abandon",
      "reset",
      "reprocess",
      "backfill",
      "reconcile",
      "compact",
      "vacuum",
      "erase",
      "expire",
      "save",
      "recover"
    )
    RunKind.All.foreach(kind => RunKind.parse(kind.name).value shouldBe kind)
    // ADR-0021 §1: an operator asks for every kind but the regular one, a reconciliation
    // (ADR-0028 §8), a compaction (ADR-0031 §1), a vacuum (ADR-0034) and the expiry of a
    // quarantine (ADR-0035), which whoever schedules the source runs. An erasure is asked for.
    // The saving of a state changes nothing of what a sequence is, and says no reason
    // (ADR-0037 §2); the taking of one from its table is an operator's (§9).
    RunKind.All.filter(_.operators) shouldBe Seq(
      RunKind.Abandon,
      RunKind.Reset,
      RunKind.Reprocess,
      RunKind.Backfill,
      RunKind.Erase,
      RunKind.Recover
    )
    // A batch is of a kind that plans one: a regular batch, the files of one read again, a
    // chunk of a backfill, or a reconciliation. A compaction plans none, and neither does a
    // vacuum, an erasure or an expiry.
    RunKind.OfBatches shouldBe
      Seq(RunKind.Regular, RunKind.Reprocess, RunKind.Backfill, RunKind.Reconcile)
    RunKind.parse("replay").left.value shouldBe
      "must be one of regular, abandon, reset, reprocess, backfill, reconcile, compact, vacuum, " +
      "erase, expire, save, recover"
  }

  test("a kind acts on the regular sequence of its source, on a backfill's, or on either") {
    // ADR-0021 §5: a backfill on its own sequence alone; a batch is given up in the sequence
    // that it is planned in; the state of a source and its files are its regular sequence's.
    // And a compaction, a vacuum, an erasure and an expiry are seen beside the runs of the
    // regular sequence of their source.
    RunKind.All.filter(_.ofRegular) shouldBe Seq(
      RunKind.Regular,
      RunKind.Abandon,
      RunKind.Reset,
      RunKind.Reprocess,
      RunKind.Reconcile,
      RunKind.Compact,
      RunKind.Vacuum,
      RunKind.Erase,
      RunKind.Expire,
      RunKind.Save,
      RunKind.Recover
    )
    // The state of a backfill is saved, and taken from its table, under the lease of the
    // backfill (ADR-0037 §2, §9).
    RunKind.All.filter(_.ofBackfills) shouldBe
      Seq(RunKind.Abandon, RunKind.Backfill, RunKind.Save, RunKind.Recover)
    // Each acts on one at least.
    RunKind.All.filterNot(kind => kind.ofRegular || kind.ofBackfills) shouldBe empty
  }

  test("a kind acts on the sequences of any layer, but for a reconciliation and an erasure") {
    // ADR-0028 §8: what a reconciliation marks is rows of Silver. Bronze marks none.
    RunKind.All.filterNot(_.of(Layer.Bronze)) shouldBe Seq(RunKind.Reconcile)
    // ADR-0035: an erasure is of a source, and of both its layers at once: its run is one, and
    // is seen in Bronze, where the rows of a source arrive.
    RunKind.All.filterNot(_.of(Layer.Silver)) shouldBe Seq(RunKind.Erase)
  }

  test(
    "a failure has one of the four classes of the requirements, or is a mistake of the application"
  ) {
    // RF-14: transient, permanent, data, conflict; and what nothing classified (ADR-0022 §3).
    // They are a column of the audit trail.
    FailureClass.All.map(_.name) shouldBe
      Seq("transient", "conflict", "permanent", "data", "internal")
    FailureClass.All.foreach(failure => FailureClass.parse(failure.name).value shouldBe failure)
    FailureClass.parse("TRANSIENT").left.value shouldBe
      "must be one of transient, conflict, permanent, data, internal"
  }

  test("the statuses of a batch have the names of the contract") {
    BatchStatus.All.map(_.name) shouldBe Seq("PLANNED", "COMMITTED", "ABANDONED")
    BatchStatus.All.foreach(status => BatchStatus.parse(status.name).value shouldBe status)
    BatchStatus.parse("RUNNING").left.value shouldBe "must be one of PLANNED, COMMITTED, ABANDONED"
  }

  test("a batch that is planned is committed or abandoned, and stays so") {
    import BatchStatus._
    val allowed = for {
      from <- BatchStatus.All
      to <- BatchStatus.All
      if BatchStatus.mayBecome(from, to)
    } yield from -> to

    allowed shouldBe Seq(Planned -> Committed, Planned -> Abandoned)
    Planned.ended shouldBe false
    // A number belongs to one plan for ever: a committed batch is not planned again.
    BatchStatus.mayBecome(Committed, Planned) shouldBe false
    BatchStatus.mayBecome(Abandoned, Planned) shouldBe false
  }
}
