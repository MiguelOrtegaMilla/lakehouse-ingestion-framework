package lakehouse.ingestion.core.control

import java.time.Instant

import lakehouse.ingestion.core.config.{RelativePath, SourceId}
import org.scalatest.{EitherValues, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** What a run is known by when it starts, and how it says it ended. */
final class RunsSpec extends AnyFunSuite with Matchers with EitherValues with OptionValues {

  private val started = Instant.parse("2026-11-18T09:10:25.123Z")

  test("an instance is a host, a process and when the process started") {
    InstanceId.of("ingest-7f9c", 4242, started).value shouldBe "ingest-7f9c:4242:1794993025123"
    // In a container every process is number 1: the start tells two of them apart.
    InstanceId.of("worker", 1, started) should not be InstanceId.of(
      "worker",
      1,
      started.plusMillis(1)
    )
  }

  test("a host name that is not one does not get into the audit trail as it came") {
    InstanceId.of("", 7, started).value shouldBe "unknown-host:7:1794993025123"
    InstanceId.of("host:with\ncolons and spaces\u001b[2J", 7, started).value shouldBe
      "hostwithcolonsandspaces2J:7:1794993025123"
    InstanceId.of("h" * 500, 7, started).value.length should be <= InstanceId.MaxLength
  }

  test("an instance is read back as it was written, and what is not one is refused") {
    val id = InstanceId.of("db-host.internal", 99, started)
    InstanceId.parse(id.value).value shouldBe id
    // What the LogStore writes for its own commits is one as well.
    InstanceId.parse("host:1:app-20261118").isRight shouldBe true

    InstanceId.parse("").left.value shouldBe "is empty"
    InstanceId.parse("a b").left.value shouldBe "has a space or a control character in it"
    InstanceId.parse("x" * 201).left.value shouldBe "is longer than 200 characters"
  }

  test("a regular run takes the lease and the sequence of its source and its layer") {
    val start = RunStart(
      RunId.generate(),
      SourceId.parse("sales.orders").value,
      Layer.Silver,
      RunKind.Regular,
      InstanceId.of("host", 1, started),
      "0.1.0+3f2a9c1d7e4b",
      "0" * 64
    )

    start.leaseKey.value shouldBe "sales.orders/silver"
    start.txnAppId.value shouldBe "sales.orders/silver"
  }

  private def starting(
      kind: RunKind,
      request: Option[OperatorRequest],
      backfill: Option[BackfillId] = None,
      layer: Layer = Layer.Bronze
  ) =
    RunStart(
      RunId.generate(),
      SourceId.parse("sales.orders").value,
      layer,
      kind,
      InstanceId.of("host", 1, started),
      "0.1.0",
      "0" * 64,
      request,
      backfill
    )

  private val history = BackfillId.parse("history-2024").value
  private val asked = OperatorRequest.of("ops.oncall", "load the history before start").value

  test("an operator's action says who asked for it and why, and no other run does") {
    val moved = OperatorRequest.of("ops.oncall", "the directory of the source was moved").value
    val abandon = starting(RunKind.Abandon, Some(moved))
    abandon.request.value.requestedBy shouldBe "ops.oncall"
    abandon.request.value.reason shouldBe "the directory of the source was moved"
    // An action of an operator is on the sequence of the source, under its lease.
    abandon.leaseKey.value shouldBe "sales.orders/bronze"
    abandon.txnAppId.value shouldBe "sales.orders/bronze"

    an[IllegalArgumentException] should be thrownBy starting(RunKind.Reset, None)
    an[IllegalArgumentException] should be thrownBy starting(RunKind.Regular, Some(moved))
  }

  test("a reconciliation is a run of the regular sequence of its source in Silver, and no other") {
    def reconciling(
        request: Option[OperatorRequest] = None,
        backfill: Option[BackfillId] = None
    ) = starting(RunKind.Reconcile, request, backfill, Layer.Silver)

    // Under the lease of the runs of the source into Silver, so that no range is merged beside
    // it (ADR-0028 §8).
    val start = reconciling()
    start.leaseKey.value shouldBe "sales.orders/silver"
    start.txnAppId.value shouldBe "sales.orders/silver"

    val ofBronze = the[IllegalArgumentException] thrownBy starting(RunKind.Reconcile, None)
    ofBronze.getMessage shouldBe
      "requirement failed: a run of the kind reconcile does not act on a sequence of bronze"
    // It is no action of an operator, and reads no range on a sequence of its own.
    an[IllegalArgumentException] should be thrownBy reconciling(Some(asked))
    an[IllegalArgumentException] should be thrownBy reconciling(backfill = Some(history))
  }

  test("a compaction is a run of its source and layer that holds the lease of its table") {
    val orders = SourceId.parse("sales.orders").value
    def table(name: String): CompactedTable =
      CompactedTable(
        RelativePath.stored(name).value,
        LeaseKey.compaction(s"file:/srv/lake/$name").value
      )
    val ofSilver = table("silver/sales/orders")
    def compacting(
        compacts: Option[CompactedTable],
        kind: RunKind = RunKind.Compact,
        layer: Layer = Layer.Silver,
        request: Option[OperatorRequest] = None,
        backfill: Option[BackfillId] = None
    ) =
      RunStart(
        RunId.generate(),
        orders,
        layer,
        kind,
        InstanceId.of("host", 1, started),
        "0.1.0",
        "0" * 64,
        request,
        backfill,
        compacts
      )

    // ADR-0031 §1: under the lease of the compaction of its table, so that one runs at a time,
    // whichever source of the table asked for it; and of the regular sequence of its source,
    // beside whose runs it is seen, though it plans no batch of it.
    val start = compacting(Some(ofSilver))
    start.leaseKey.value shouldBe "compaction:file:/srv/lake/silver/sales/orders"
    start.txnAppId.value shouldBe "sales.orders/silver"
    start.leaseKey should not be LeaseKey.of(orders, Layer.Silver)
    // Of Bronze as of Silver, and of the quarantine of the source in either (ADR-0033 §5):
    // another table, and so another lease.
    val quarantine =
      compacting(Some(table("_quarantine/bronze/sales.orders")), layer = Layer.Bronze)
    quarantine.leaseKey.value shouldBe "compaction:file:/srv/lake/_quarantine/bronze/sales.orders"
    quarantine.txnAppId.value shouldBe "sales.orders/bronze"

    // It says its table, and no other run says one.
    val none = the[IllegalArgumentException] thrownBy compacting(None)
    none.getMessage shouldBe "requirement failed: a run of the kind compact says the table " +
      "that it compacts exactly when it is a compaction"
    an[IllegalArgumentException] should be thrownBy
      compacting(Some(ofSilver), kind = RunKind.Regular)
    // It is no action of an operator, and it is of no backfill.
    an[IllegalArgumentException] should be thrownBy compacting(
      Some(ofSilver),
      request = Some(asked)
    )
    an[IllegalArgumentException] should be thrownBy
      compacting(Some(ofSilver), backfill = Some(history))
    // And its lease is that of a compaction: that of a sequence is its runs'.
    val ofASequence = the[IllegalArgumentException] thrownBy
      CompactedTable(ofSilver.name, LeaseKey.of(orders, Layer.Silver))
    ofASequence.getMessage shouldBe "requirement failed: a compaction runs under the lease of " +
      "the compaction of its table, and sales.orders/silver is that of a sequence"
  }

  test("a vacuum is a run of its source and layer that holds the lease of its table") {
    val orders = SourceId.parse("sales.orders").value
    def table(name: String): VacuumedTable =
      VacuumedTable(
        RelativePath.stored(name).value,
        LeaseKey.compaction(s"file:/srv/lake/$name").value
      )
    val ofSilver = table("silver/sales/orders")
    def vacuuming(
        vacuums: Option[VacuumedTable],
        kind: RunKind = RunKind.Vacuum,
        layer: Layer = Layer.Silver,
        request: Option[OperatorRequest] = None,
        backfill: Option[BackfillId] = None,
        compacts: Option[CompactedTable] = None
    ) =
      RunStart(
        RunId.generate(),
        orders,
        layer,
        kind,
        InstanceId.of("host", 1, started),
        "0.1.0",
        "0" * 64,
        request,
        backfill,
        compacts,
        vacuums
      )

    // ADR-0034: under the lease of the compaction of its table, and none of its own, so that
    // one run of the two has the table at a time; and of the regular sequence of its source,
    // beside whose runs it is seen, though it plans no batch of it.
    val start = vacuuming(Some(ofSilver))
    start.leaseKey.value shouldBe "compaction:file:/srv/lake/silver/sales/orders"
    start.txnAppId.value shouldBe "sales.orders/silver"
    // Of Bronze as of Silver, and of the quarantine of the source in either.
    val quarantine = vacuuming(Some(table("_quarantine/bronze/sales.orders")), layer = Layer.Bronze)
    quarantine.leaseKey.value shouldBe "compaction:file:/srv/lake/_quarantine/bronze/sales.orders"
    quarantine.txnAppId.value shouldBe "sales.orders/bronze"

    // It says its table, and no other run says one: nor a compaction, which says its own.
    val none = the[IllegalArgumentException] thrownBy vacuuming(None)
    none.getMessage shouldBe "requirement failed: a run of the kind vacuum says the table " +
      "that it vacuums exactly when it is a vacuum"
    an[IllegalArgumentException] should be thrownBy
      vacuuming(Some(ofSilver), kind = RunKind.Regular)
    val compacted = CompactedTable(ofSilver.name, ofSilver.lease)
    an[IllegalArgumentException] should be thrownBy
      vacuuming(Some(ofSilver), kind = RunKind.Compact, compacts = Some(compacted))
    an[IllegalArgumentException] should be thrownBy
      vacuuming(Some(ofSilver), compacts = Some(compacted))
    // It is no action of an operator, and it is of no backfill.
    an[IllegalArgumentException] should be thrownBy
      vacuuming(Some(ofSilver), request = Some(asked))
    an[IllegalArgumentException] should be thrownBy
      vacuuming(Some(ofSilver), backfill = Some(history))
    // And its lease is that of a table: that of a sequence is its runs'.
    val ofASequence = the[IllegalArgumentException] thrownBy
      VacuumedTable(ofSilver.name, LeaseKey.of(orders, Layer.Silver))
    ofASequence.getMessage shouldBe "requirement failed: a vacuum runs under the lease of the " +
      "compaction of its table, and sales.orders/silver is that of a sequence"
  }

  test("an expiry is a run of its source and layer that holds the lease of its quarantine") {
    val orders = SourceId.parse("sales.orders").value
    val quarantine = ExpiredTable(
      RelativePath.stored("_quarantine/bronze/sales.orders").value,
      LeaseKey.compaction("file:/srv/lake/_quarantine/bronze/sales.orders").value
    )
    def expiring(
        expires: Option[ExpiredTable],
        kind: RunKind = RunKind.Expire,
        request: Option[OperatorRequest] = None,
        backfill: Option[BackfillId] = None,
        vacuums: Option[VacuumedTable] = None
    ) =
      RunStart(
        RunId.generate(),
        orders,
        Layer.Bronze,
        kind,
        InstanceId.of("host", 1, started),
        "0.1.0",
        "0" * 64,
        request,
        backfill,
        vacuums = vacuums,
        expires = expires
      )

    // ADR-0035: under the lease of the compaction of its table, as a vacuum, so that one run
    // of the kinds that take it has the table at a time; and of the regular sequence of its
    // source, beside whose runs it is seen.
    val start = expiring(Some(quarantine))
    start.leaseKey.value shouldBe "compaction:file:/srv/lake/_quarantine/bronze/sales.orders"
    start.txnAppId.value shouldBe "sales.orders/bronze"
    start.holdsATable shouldBe true

    // It says its table, and no other run says one: nor a vacuum, which says its own.
    val none = the[IllegalArgumentException] thrownBy expiring(None)
    none.getMessage shouldBe "requirement failed: a run of the kind expire says the quarantine " +
      "that it expires exactly when it is an expiry"
    an[IllegalArgumentException] should be thrownBy
      expiring(Some(quarantine), kind = RunKind.Regular)
    val vacuumed = VacuumedTable(quarantine.name, quarantine.lease)
    an[IllegalArgumentException] should be thrownBy
      expiring(Some(quarantine), kind = RunKind.Vacuum, vacuums = Some(vacuumed))
    an[IllegalArgumentException] should be thrownBy
      expiring(Some(quarantine), vacuums = Some(vacuumed))
    // It is no action of an operator, and it is of no backfill.
    an[IllegalArgumentException] should be thrownBy
      expiring(Some(quarantine), request = Some(asked))
    an[IllegalArgumentException] should be thrownBy
      expiring(Some(quarantine), backfill = Some(history))
    // And its lease is that of a table: that of a sequence is its runs'.
    val ofASequence = the[IllegalArgumentException] thrownBy
      ExpiredTable(quarantine.name, LeaseKey.of(orders, Layer.Bronze))
    ofASequence.getMessage shouldBe "requirement failed: an expiry runs under the lease of the " +
      "compaction of its table, and sales.orders/bronze is that of a sequence"
  }

  test("an erasure is a run of its source that an operator asks for, and says how many keys") {
    val orders = SourceId.parse("sales.orders").value
    val week = 7L * 24 * 3600 * 1000
    def erasing(
        erases: Option[Erasure],
        kind: RunKind = RunKind.Erase,
        layer: Layer = Layer.Bronze,
        request: Option[OperatorRequest] = Some(asked),
        backfill: Option[BackfillId] = None
    ) =
      RunStart(
        RunId.generate(),
        orders,
        layer,
        kind,
        InstanceId.of("host", 1, started),
        "0.1.0",
        "0" * 64,
        request,
        backfill,
        erases = erases
      )

    // ADR-0035: its row is of Bronze, and the lease of its row is that of the regular sequence
    // of its source there. It is told how many keys, and never which.
    val start = erasing(Some(Erasure(keys = 3, keepsRejectedMillis = week)))
    start.leaseKey.value shouldBe "sales.orders/bronze"
    start.txnAppId.value shouldBe "sales.orders/bronze"
    start.holdsATable shouldBe false
    start.erases.value.keys shouldBe 3

    val none = the[IllegalArgumentException] thrownBy erasing(None)
    none.getMessage shouldBe "requirement failed: a run of the kind erase says how many keys " +
      "it erases exactly when it is an erasure"
    an[IllegalArgumentException] should be thrownBy
      erasing(Some(Erasure(3, week)), kind = RunKind.Reset)
    // An operator asks for it; it is of no layer but that of its row, and of no backfill.
    an[IllegalArgumentException] should be thrownBy erasing(Some(Erasure(3, week)), request = None)
    val ofSilver = the[IllegalArgumentException] thrownBy
      erasing(Some(Erasure(3, week)), layer = Layer.Silver)
    ofSilver.getMessage shouldBe "requirement failed: a run of the kind erase does not act on " +
      "a sequence of silver"
    an[IllegalArgumentException] should be thrownBy
      erasing(Some(Erasure(3, week)), backfill = Some(history))
    // Of a key at least, and of a source that keeps what it rejected for some time.
    an[IllegalArgumentException] should be thrownBy Erasure(0, week)
    an[IllegalArgumentException] should be thrownBy Erasure(3, 0)
  }

  test("a run that deletes rows says how its table stood, and the commits that it made there") {
    val table = RelativePath.stored("silver/sales/orders").value
    val lease = LeaseKey.compaction("file:/srv/lake/silver/sales/orders").value
    val week = 7L * 24 * 3600 * 1000
    val looked = Deletion(table, lease, 12, week, 30 * week, deletionVectors = false)
    looked.rejectedBefore shouldBe None
    // Under the lease of the compaction of the table, and from a version that a table has.
    an[IllegalArgumentException] should be thrownBy
      looked.copy(lease = LeaseKey.of(SourceId.parse("sales.orders").value, Layer.Silver))
    an[IllegalArgumentException] should be thrownBy looked.copy(from = -1)
    an[IllegalArgumentException] should be thrownBy looked.copy(keepsFilesMillis = -1)
    an[IllegalArgumentException] should be thrownBy looked.copy(keepsLogMillis = -1)

    // The commit that deleted the rows, and the one that purged the table after it.
    val deleted = Deleted.Delete(13, rows = 4, started)
    val purged = Deleted.Purge(14, started.plusSeconds(2))
    Deleted(Some(deleted), Some(purged)).firstVersion shouldBe Some(13)
    // One that found nothing to delete purges what a run before it left under a vector.
    Deleted(None, Some(purged)).firstVersion shouldBe Some(14)
    Deleted.Nothing.firstVersion shouldBe None
    val before = the[IllegalArgumentException] thrownBy
      Deleted(Some(deleted), Some(purged.copy(version = 13)))
    before.getMessage should startWith(
      "requirement failed: the commit that purges a table comes after the one that deleted from it"
    )
    an[IllegalArgumentException] should be thrownBy deleted.copy(rows = -1)
    an[IllegalArgumentException] should be thrownBy deleted.copy(version = 0)
    an[IllegalArgumentException] should be thrownBy purged.copy(version = 0)
  }

  test("a run of a backfill takes the lease and the sequence of its backfill") {
    val chunk = starting(RunKind.Backfill, Some(asked), Some(history))
    chunk.backfill shouldBe Some(history)
    chunk.txnAppId shouldBe TxnAppId.backfill(chunk.source, Layer.Bronze, history)
    chunk.leaseKey shouldBe LeaseKey.backfill(chunk.source, Layer.Bronze, history)
    chunk.leaseKey.value shouldBe "sales.orders/bronze/backfill/history-2024"
    chunk.txnAppId.value shouldBe chunk.leaseKey.value
    // An operator's run that gives up a chunk of it acts on the same sequence.
    starting(RunKind.Abandon, Some(asked), Some(history)).leaseKey shouldBe chunk.leaseKey
  }

  test("a run acts on a sequence that its kind may act on, and on no other") {
    // A backfill on its own sequence, and nowhere else.
    val regular = the[IllegalArgumentException] thrownBy starting(RunKind.Backfill, Some(asked))
    regular.getMessage shouldBe "requirement failed: a run of the kind backfill does not act " +
      "on the regular sequence of its source"
    // The regular sequence alone for a run, a reset and a reprocess: the state of a source and
    // its files are its regular sequence's.
    Seq(RunKind.Regular -> None, RunKind.Reset -> Some(asked), RunKind.Reprocess -> Some(asked))
      .foreach { case (kind, request) =>
        withClue(s"$kind: ") {
          val refused =
            the[IllegalArgumentException] thrownBy starting(kind, request, Some(history))
          refused.getMessage shouldBe s"requirement failed: a run of the kind $kind does not " +
            "act on the sequence of the backfill history-2024"
        }
      }
    // A backfill is asked for by an operator, as every action of one.
    an[IllegalArgumentException] should be thrownBy starting(RunKind.Backfill, None, Some(history))
  }

  test("who asked is kept as a name, whatever the process says it is") {
    // A user of a domain, and one with characters that a terminal would obey.
    OperatorRequest.of("CORP\\ana.ortiz", "r").value.requestedBy shouldBe "CORP\\ana.ortiz"
    OperatorRequest.of("ops\u001b[2J user", "r").value.requestedBy shouldBe "ops2Juser"
    OperatorRequest.of("", "r").value.requestedBy shouldBe "unknown"
    OperatorRequest.of("\n\t", "r").value.requestedBy shouldBe "unknown"
    OperatorRequest
      .of("u" * 500, "r")
      .value
      .requestedBy
      .length shouldBe OperatorRequest.MaxRequestedBy
  }

  test("why is one line that a person wrote, kept as written, or refused") {
    OperatorRequest.of("u", "  the plan names a directory that is gone  ").value.reason shouldBe
      "the plan names a directory that is gone"
    OperatorRequest.of("u", "año, ¿por qué? ✓").value.reason shouldBe "año, ¿por qué? ✓"
    OperatorRequest.of("u", "x" * 1000).value.reason should have length 1000

    OperatorRequest.of("u", "   ").left.value should include("says nothing")
    OperatorRequest.of("u", "x" * 1001).left.value shouldBe
      "--reason is longer than 1000 characters"
    OperatorRequest.of("u", "two\nlines").left.value should startWith(
      "--reason has U+000A LINE FEED (LF) at position 4"
    )
    OperatorRequest.of("u", "clear\u001b[2J").left.value should include("U+001B")
    // A character that hides what is written: a mark that reverses the text after it.
    OperatorRequest.of("u", "abc\u202Edef").left.value should include("U+202E")
  }

  test("a run that was running says that it succeeded or failed, and nothing else") {
    RunEnd.Succeeded().status shouldBe RunStatus.Succeeded
    RunEnd
      .Failed(FailureClass.Transient, "the database did not answer")
      .status shouldBe RunStatus.Failed
    // Each is a status that a running run may come to, and neither is one it is born with.
    Seq(RunEnd.Succeeded().status, RunEnd.Failed(FailureClass.Data, "").status).foreach { status =>
      RunStatus.mayBecome(RunStatus.Running, status) shouldBe true
    }
  }

  test("a compaction says what it did when it ends, and its commit where it made one") {
    val commit = Compaction.Commit(
      version = 12,
      filesRemoved = 40,
      bytesRemoved = 4000,
      filesAdded = 1,
      bytesAdded = 3900
    )
    val ended =
      RunEnd.Succeeded(compaction =
        Some(Compaction(whole = false, underLeases = false, Some(commit)))
      )
    ended.compaction.value.commit.value shouldBe commit
    // One that lost every attempt says how it tried, and no commit.
    RunEnd
      .Failed(
        FailureClass.Conflict,
        "lost to a run of the source",
        compaction = Some(Compaction(whole = true, underLeases = true, None))
      )
      .compaction
      .value
      .commit shouldBe None
    // And a run that is no compaction says none.
    RunEnd.Succeeded().compaction shouldBe None
    RunEnd.Failed(FailureClass.Transient, "").compaction shouldBe None
    an[IllegalArgumentException] should be thrownBy commit.copy(filesAdded = -1)
  }

  test("a vacuum says what it did when it ends: by what it went, and its commits") {
    val horizon = Instant.parse("2026-12-11T08:00:00Z")
    val start = Vacuum.Start(version = 12, filesToDelete = 40, bytesToDelete = 4000)
    val end = Vacuum.End(version = 13, filesDeleted = 40, directories = 3, completed = true)
    val week = 7L * 24 * 3600 * 1000
    val did = Vacuum(week, Some(horizon), Some(start), Some(end))
    RunEnd.Succeeded(vacuum = Some(did)).vacuum.value shouldBe did
    did.filesLeft shouldBe None
    // One that was denied the delete of a file completed all the same, and its counts say it.
    did.copy(end = Some(end.copy(filesDeleted = 38))).filesLeft shouldBe Some(2L)
    // One that died between its two commits says how many it was to delete, and no more.
    did.copy(end = None).filesLeft shouldBe None

    // The commit of an end is of a vacuum that started, and comes after that of its start.
    an[IllegalArgumentException] should be thrownBy did.copy(start = None)
    an[IllegalArgumentException] should be thrownBy did.copy(end = Some(end.copy(version = 12)))
    an[IllegalArgumentException] should be thrownBy did.copy(retentionMillis = -1)
    an[IllegalArgumentException] should be thrownBy start.copy(filesToDelete = -1)
    an[IllegalArgumentException] should be thrownBy end.copy(directories = -1)

    // What it left of the log of its table, after its end: a checkpoint of a version that has
    // the commit of its end, and the commits from one that is no later.
    val left = Vacuum.Log(checkpoint = 13, firstCommit = 9, tempsRemoved = 14, tempsKept = 1)
    did.copy(log = Some(left)).log.value shouldBe left
    did.copy(log = Some(left.copy(checkpoint = 20, firstCommit = 20))).log should not be empty
    an[IllegalArgumentException] should be thrownBy did.copy(log = Some(left.copy(checkpoint = 12)))
    an[IllegalArgumentException] should be thrownBy did.copy(end = None, log = Some(left))
    an[IllegalArgumentException] should be thrownBy left.copy(firstCommit = 14)
    an[IllegalArgumentException] should be thrownBy left.copy(tempsRemoved = -1)

    // One that deleted nothing for a run in flight says by what horizon it went, which run it
    // was, and no commit.
    val inFlight = RunId.generate()
    val kept = RunEnd.Failed(
      FailureClass.Transient,
      "a run that writes the table started before its horizon",
      vacuum = Some(Vacuum(week, Some(horizon), None, None)),
      keptFor = Some(inFlight)
    )
    kept.keptFor shouldBe Some(inFlight)
    an[IllegalArgumentException] should be thrownBy kept.copy(vacuum = Some(did))
    an[IllegalArgumentException] should be thrownBy kept.copy(vacuum = None)
    // And a run that is no vacuum says none of it.
    RunEnd.Succeeded().vacuum shouldBe None
    RunEnd.Succeeded().keptFor shouldBe None
    RunEnd.Failed(FailureClass.Transient, "").vacuum shouldBe None
  }

  test("a count that nothing counted is missing, which is not zero") {
    RunCounts.Nothing shouldBe RunCounts(None, None, None, None, None, None, None)
    RunCounts(rowsRead = Some(0)) should not be RunCounts.Nothing
    RunEnd.Succeeded().counts shouldBe RunCounts.Nothing
  }
}
