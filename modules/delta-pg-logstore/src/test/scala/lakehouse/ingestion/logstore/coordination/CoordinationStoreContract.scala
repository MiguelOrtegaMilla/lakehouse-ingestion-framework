package lakehouse.ingestion.logstore.coordination

import java.io.IOException
import java.util.UUID

import lakehouse.ingestion.logstore.Concurrently
import lakehouse.ingestion.logstore.coordination.RegisterResult.{AlreadyRegistered, Registered}
import lakehouse.ingestion.logstore.coordination.TakeResult.{
  ChangedSinceBase,
  EpochNotInForce,
  EpochOfAnotherWriter,
  NotRegistered,
  OtherEpochNotInForce,
  RegistrationChanged,
  Taken,
  TakenBy
}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the commit protocol may assume of any `CoordinationStore`.
 *
 * Each implementation has a suite that extends this one. The in-memory store used by the
 * protocol's unit tests and the PostgreSQL store used in production therefore pass the same
 * tests, and a behaviour the protocol relies on cannot hold in one and not in the other.
 *
 * Every test works on tables of its own, so the store under test may be shared between tests,
 * and need not be empty.
 */
abstract class CoordinationStoreContract extends AnyFunSuite with Matchers {

  import CoordinationStoreContract._

  /** The store under test. */
  protected def store: CoordinationStore

  test("a table is not coordinated until it is registered") {
    val table = newTable()

    store.registration(table) shouldBe None

    val made = registrationBy(store.register(table, Registration.NotYetCreated, None))
    made shouldBe Registration(table, Registration.NotYetCreated, None, None, made.generation)
    store.registration(table) shouldBe Some(made)
  }

  test("every registration has a generation of its own") {
    val generations = (1 to 3).map { _ =>
      registrationBy(store.register(newTable(), Registration.NotYetCreated, None)).generation
    }

    generations.distinct shouldBe generations
  }

  test("registering a table again keeps the first registration") {
    val table = newTable()
    val first = registrationBy(store.register(table, 41L, Some("id-of-the-adopted-table")))
    (first.registeredVersion, first.deltaTableId) shouldBe
      ((41L, Some("id-of-the-adopted-table")))

    store.register(table, 99L, Some("another-id")) shouldBe AlreadyRegistered(first)
    store.register(table, 41L, Some("id-of-the-adopted-table")) shouldBe AlreadyRegistered(first)

    store.registration(table) shouldBe Some(first)
  }

  test("a registration needs a version of -1 or above") {
    an[IllegalArgumentException] should be thrownBy store.register(newTable(), -2L, None)
  }

  test("no version can be taken on a table that is not registered") {
    val table = newTable()

    store.take(claim(table, 0L)) shouldBe NotRegistered

    store.entry(table, 0L) shouldBe None
    store.latestEntry(table) shouldBe None
  }

  test("a claim under a generation that the registration does not have takes nothing") {
    val table = registered()
    val current = generationOf(table)
    // What a writer holds that read the registry of an earlier registration of the table.
    val stale = claim(table, 0L).copy(generation = current - 1)

    store.take(stale) shouldBe RegistrationChanged

    store.entry(table, 0L) shouldBe None
    // The version is free for a writer that read the registration as it is.
    store.take(stale.copy(generation = current)) shouldBe Taken
  }

  test("the first claim takes the version, and a later one is told who owns it") {
    val table = registered()
    val run = UUID.randomUUID()
    val generation = generationOf(table)
    val first = Claim(table, 3L, ".tmp/3.json.first", "host-a:1:app", Some(run), generation)
    val owned = CommitEntry(
      table,
      3L,
      ".tmp/3.json.first",
      complete = false,
      "host-a:1:app",
      Some(run),
      changesMetadata = Some(true),
      basedOn = None
    )

    store.take(first) shouldBe Taken
    store.entry(table, 3L) shouldBe Some(owned)

    val second = Claim(table, 3L, ".tmp/3.json.second", "host-b:2:app", None, generation)
    store.take(second) shouldBe TakenBy(owned)
    store.entry(table, 3L) shouldBe Some(owned)
  }

  test("a claim that is repeated gets the same answer") {
    val table = registered()
    val winner = claim(table, 5L)
    val loser = claim(table, 5L)

    store.take(winner) shouldBe Taken
    val lost = store.take(loser)
    lost shouldBe a[TakenBy]

    // The winner whose reply was lost learns that the version is its own, not somebody else's.
    store.take(winner) shouldBe Taken
    store.take(loser) shouldBe lost
    store.entry(table, 5L).map(_.tempPath) shouldBe Some(winner.tempPath)
  }

  test("the latest entry is the one with the highest version, as a number") {
    val table = registered()
    store.latestEntry(table) shouldBe None

    // Neither the order of arrival nor the order of the versions as text.
    Seq(9L, 100L, 10L, 2L).foreach(version => store.take(claim(table, version)) shouldBe Taken)

    store.latestEntry(table).map(_.version) shouldBe Some(100L)
  }

  test("an entry is completed through its own temporary path, and stays complete") {
    val table = registered()
    val owner = claim(table, 0L)
    store.take(owner) shouldBe Taken

    // Not the entry of this version: nothing changes.
    store.complete(table, 0L, ".tmp/0.json.somebody-else") shouldBe false
    store.complete(table, 1L, owner.tempPath) shouldBe false
    store.entry(table, 0L).map(_.complete) shouldBe Some(false)

    store.complete(table, 0L, owner.tempPath) shouldBe true
    store.entry(table, 0L).map(_.complete) shouldBe Some(true)

    // A recoverer and the writer may both acknowledge the same commit.
    store.complete(table, 0L, owner.tempPath) shouldBe true
    store.entry(table, 0L).map(_.complete) shouldBe Some(true)
    // Completion does not free the version.
    store.take(claim(table, 0L)) shouldBe a[TakenBy]
  }

  test("a taint shows in the registration, and its first reason stays") {
    val table = registered()

    store.taint(table, "commit 7 has no entry")
    store.taint(table, "commit 9 differs from its entry")

    val registration = store.registration(table).value
    registration.isTainted shouldBe true
    registration.taintReason shouldBe Some("commit 7 has no entry")
  }

  test("a table that is not registered cannot be tainted") {
    val table = newTable()

    an[IOException] should be thrownBy store.taint(table, "commit 7 has no entry")

    store.registration(table) shouldBe None
  }

  test("tables do not see each other's entries or taints") {
    val one = registered()
    val other = registered()
    store.take(claim(one, 0L)) shouldBe Taken
    store.taint(one, "commit 7 has no entry")

    store.entry(other, 0L) shouldBe None
    store.latestEntry(other) shouldBe None
    store.registration(other).value.isTainted shouldBe false
    store.take(claim(other, 0L)) shouldBe Taken
  }

  test("of many writers that claim one version at once, exactly one takes it") {
    val table = registered()
    val claims = (1 to Writers).map(_ => claim(table, 0L))

    val results = Concurrently.atOnce(claims)(store.take)

    val winners = claims.zip(results).collect { case (claim, Taken) => claim }
    winners should have size 1
    val owner = store.entry(table, 0L).value
    owner.tempPath shouldBe winners.head.tempPath
    // Every other writer is told the same owner.
    results.filterNot(_ == Taken).distinct shouldBe Seq(TakenBy(owner))
  }

  test("of many writers that register one table at once, exactly one registers it") {
    val table = newTable()
    val versions = (1 to Writers).map(_.toLong)

    val results = Concurrently.atOnce(versions)(version => store.register(table, version, None))

    val winners = versions.zip(results).collect { case (version, _: Registered) => version }
    winners should have size 1
    val kept = store.registration(table).value
    kept.registeredVersion shouldBe winners.head
    results.distinct should contain theSameElementsAs
      Seq(Registered(kept), AlreadyRegistered(kept))
  }

  // ---------------------------------------------------------------------------------------------
  // The epoch that a writer commits under (ADR-0019)
  // ---------------------------------------------------------------------------------------------

  test("the epoch in force under a key is the latest that was announced, and only grows") {
    val key = newKey()

    store.announce(WriterEpoch(key, 3L), Writer).epoch shouldBe 3L
    // Again, as a writer whose reply was lost asks: the same answer, and nothing changed.
    store.announce(WriterEpoch(key, 3L), Writer).epoch shouldBe 3L
    store.announce(WriterEpoch(key, 5L), Writer).epoch shouldBe 5L
    // An earlier one changes nothing, and whoever announced it is told which is in force.
    store.announce(WriterEpoch(key, 4L), Writer).epoch shouldBe 5L
    store.announce(WriterEpoch(key, 1L), Writer).epoch shouldBe 5L
    // Another key has its own.
    store.announce(WriterEpoch(newKey(), 1L), Writer).epoch shouldBe 1L
  }

  test("the epochs in force are read, each under its key and with the run that it is of") {
    val (one, other) = (newKey(), newKey())
    val later = UUID.randomUUID()
    store.announce(WriterEpoch(one, 2L), Writer)
    store.announce(WriterEpoch(other, 1L), Writer)

    val read = store.epochsInForce()
    read.get(one) shouldBe Some(EpochInForce(2L, Some(Writer)))
    read.get(other) shouldBe Some(EpochInForce(1L, Some(Writer)))
    read.get(newKey()) shouldBe None

    // The one that took the work over is in turn from its announcement, and the other no more.
    store.announce(WriterEpoch(one, 3L), later)
    store.epochsInForce().get(one) shouldBe Some(EpochInForce(3L, Some(later)))
    store.epochsInForce().get(other) shouldBe Some(EpochInForce(1L, Some(Writer)))
  }

  test("an epoch is 1 or more, and is of a key") {
    an[IllegalArgumentException] should be thrownBy WriterEpoch(newKey(), 0L)
    an[IllegalArgumentException] should be thrownBy WriterEpoch("  ", 1L)
  }

  test("a claim under the epoch in force takes its version") {
    val table = registered()
    val turn = WriterEpoch(newKey(), 2L)
    store.announce(turn, Writer).epoch shouldBe 2L

    store.take(claim(table, 0L).copy(epoch = Some(turn))) shouldBe Taken
    store.take(claim(table, 1L).copy(epoch = Some(turn))) shouldBe Taken

    store.latestEntry(table).map(_.version) shouldBe Some(1L)
  }

  test("a claim under an epoch that a later one replaced takes nothing, then or afterwards") {
    val table = registered()
    val key = newKey()
    val lost = WriterEpoch(key, 2L)
    store.announce(lost, Writer).epoch shouldBe 2L
    store.take(claim(table, 0L).copy(epoch = Some(lost))) shouldBe Taken

    store.announce(WriterEpoch(key, 3L), Writer).epoch shouldBe 3L

    val late = claim(table, 1L).copy(epoch = Some(lost))
    store.take(late) shouldBe EpochNotInForce(Some(3L))
    // However often it asks, and at whatever version.
    store.take(late) shouldBe EpochNotInForce(Some(3L))
    store.take(claim(table, 2L).copy(epoch = Some(lost))) shouldBe EpochNotInForce(Some(3L))
    store.entry(table, 1L) shouldBe None
    // The version is free for the writer that has the turn.
    store.take(claim(table, 1L).copy(epoch = Some(WriterEpoch(key, 3L)))) shouldBe Taken
  }

  test("an epoch is of the run that announced it: the same number of another run is not in force") {
    val table = registered()
    val key = newKey()
    val turn = WriterEpoch(key, 3L)
    val another = UUID.randomUUID()
    store.announce(turn, Writer) shouldBe EpochInForce(3L, Some(Writer))
    store.announce(turn, Writer).isOf(turn, Writer) shouldBe true

    // The same number, from a writer that the application numbered like the first: it is told
    // whose the epoch is, and is not in turn, however often it asks.
    val answered = store.announce(turn, another)
    answered shouldBe EpochInForce(3L, Some(Writer))
    answered.isOf(turn, another) shouldBe false
    store.announce(turn, another) shouldBe EpochInForce(3L, Some(Writer))
    // Nor does a claim of it under that epoch take a version, then or afterwards, as its own
    // epoch or as one that it holds its commit to.
    val refused = claim(table, 0L).copy(epoch = Some(turn), runId = Some(another))
    store.take(refused) shouldBe EpochOfAnotherWriter(turn, Some(Writer))
    store.take(refused) shouldBe EpochOfAnotherWriter(turn, Some(Writer))
    val own = WriterEpoch(newKey(), 1L)
    store.announce(own, another).isOf(own, another) shouldBe true
    store.take(
      claim(table, 0L).copy(epoch = Some(own), alsoHeldTo = Seq(turn), runId = Some(another))
    ) shouldBe EpochOfAnotherWriter(turn, Some(Writer))
    store.entry(table, 0L) shouldBe None
    // The writer whose epoch it is goes on, before and after the other asked.
    store.take(claim(table, 0L).copy(epoch = Some(turn))) shouldBe Taken
    store.announce(turn, Writer) shouldBe EpochInForce(3L, Some(Writer))
    store.take(claim(table, 1L).copy(epoch = Some(turn))) shouldBe Taken

    // A later epoch is of whoever announces it, and the writer of before has lost its turn.
    val next = WriterEpoch(key, 4L)
    store.announce(next, another) shouldBe EpochInForce(4L, Some(another))
    store.take(claim(table, 2L).copy(epoch = Some(turn))) shouldBe EpochNotInForce(Some(4L))
    store.announce(turn, Writer) shouldBe EpochInForce(4L, Some(another))
    store.take(claim(table, 2L).copy(epoch = Some(next), runId = Some(another))) shouldBe Taken
  }

  private def inOrderOfKeys(one: String, other: String): (String, String) =
    if (one < other) (one, other) else (other, one)

  test("of several epochs that a claim may not commit under, it is told the first by its key") {
    val table = registered()
    val another = UUID.randomUUID()
    val (low, high) = inOrderOfKeys(newKey(), newKey())
    // Its own is of another run, and the one that it is held to was never announced.
    store.announce(WriterEpoch(low, 1L), Writer).isOf(WriterEpoch(low, 1L), Writer) shouldBe true
    store.take(
      claim(table, 0L).copy(
        epoch = Some(WriterEpoch(low, 1L)),
        alsoHeldTo = Seq(WriterEpoch(high, 1L)),
        runId = Some(another)
      )
    ) shouldBe EpochOfAnotherWriter(WriterEpoch(low, 1L), Some(Writer))
    // Its own was never announced, and the one that it is held to is of another run.
    val (first, second) = inOrderOfKeys(newKey(), newKey())
    store.announce(WriterEpoch(second, 1L), Writer).epoch shouldBe 1L
    store.take(
      claim(table, 0L).copy(
        epoch = Some(WriterEpoch(first, 1L)),
        alsoHeldTo = Seq(WriterEpoch(second, 1L)),
        runId = Some(another)
      )
    ) shouldBe EpochNotInForce(None)
    // And with its own in force: the one that it is held to, and whose it is.
    store.announce(WriterEpoch(first, 1L), another).epoch shouldBe 1L
    store.take(
      claim(table, 0L).copy(
        epoch = Some(WriterEpoch(first, 1L)),
        alsoHeldTo = Seq(WriterEpoch(second, 1L)),
        runId = Some(another)
      )
    ) shouldBe EpochOfAnotherWriter(WriterEpoch(second, 1L), Some(Writer))
    store.entry(table, 0L) shouldBe None
  }

  test("an epoch is announced by a run") {
    a[NullPointerException] should be thrownBy store.announce(WriterEpoch(newKey(), 1L), null)
  }

  test("a claim that names an epoch names the run that commits under it") {
    val table = registered()
    val unnamed = CoordinationStoreContract.claim(store, table, 0L).copy(runId = None)
    an[IllegalArgumentException] should be thrownBy
      unnamed.copy(epoch = Some(WriterEpoch(newKey(), 1L)))
    // And one that names none needs no run: it is held to no epoch.
    store.take(unnamed) shouldBe Taken
  }

  test("writers that announce one epoch of a key at once: one of them is in turn, and no other") {
    (1 to Rounds).foreach { round =>
      val table = registered()
      val key = newKey()
      // Into a key with no epoch, and into one with an earlier epoch of a writer of before,
      // whose claim is in flight with them: the row is made in the one, and changed in the other.
      val before = Option.when(round % 2 == 0)(WriterEpoch(key, 1L))
      before.foreach(store.announce(_, Writer).epoch shouldBe 1L)
      val turn = WriterEpoch(key, before.fold(1L)(_.epoch + 1))
      val writers = (0 until Writers).map(_ => UUID.randomUUID())

      // Each announces and then claims a version of its own, as a writer does.
      val calls = writers.zipWithIndex.map(Right(_)) ++ before.map(Left(_))
      val results = Concurrently.atOnce(calls) {
        case Right((writer, version)) =>
          val answered = store.announce(turn, writer)
          val took = store.take(
            claim(table, version.toLong).copy(epoch = Some(turn), runId = Some(writer))
          )
          Right((writer, answered, took))
        case Left(earlier) =>
          Left(store.take(claim(table, Writers.toLong).copy(epoch = Some(earlier))))
      }

      val ofTheTurn = results.collect { case Right(result) => result }
      val inTurn = ofTheTurn.collect {
        case (writer, answered, _) if answered.isOf(turn, writer) => writer
      }
      inTurn should have size 1
      // Every one was told the same writer, and that one alone took a version.
      ofTheTurn.map(_._2).distinct shouldBe Seq(EpochInForce(turn.epoch, Some(inTurn.head)))
      ofTheTurn.collect { case (writer, _, Taken) => writer } shouldBe inTurn
      ofTheTurn.collect {
        case (writer, _, refused) if writer != inTurn.head => refused
      }.distinct shouldBe Seq(EpochOfAnotherWriter(turn, Some(inTurn.head)))
      // The writer of before took its version in its turn, or was told that it is over.
      results.collect { case Left(result) => result }.foreach { result =>
        Set[TakeResult](Taken, EpochNotInForce(Some(turn.epoch))) should contain(result)
      }
    }
  }

  test("a claim under an epoch that nobody announced takes nothing") {
    val table = registered()
    val key = newKey()

    // No epoch of the key at all, and then one that is ahead of the one in force: a writer
    // announces its epoch before it commits under it.
    store.take(claim(table, 0L).copy(epoch = Some(WriterEpoch(key, 1L)))) shouldBe
      EpochNotInForce(None)
    store.announce(WriterEpoch(key, 1L), Writer).epoch shouldBe 1L
    store.take(claim(table, 0L).copy(epoch = Some(WriterEpoch(key, 2L)))) shouldBe
      EpochNotInForce(Some(1L))

    store.entry(table, 0L) shouldBe None
  }

  test("a claim that names no epoch is held to none, whatever was announced") {
    val table = registered()
    val key = newKey()
    store.announce(WriterEpoch(key, 7L), Writer).epoch shouldBe 7L

    // A writer that no lease numbers: an operator's OPTIMIZE, a table that nobody leases.
    store.take(claim(table, 0L)) shouldBe Taken
    store.take(claim(table, 1L).copy(epoch = Some(WriterEpoch(key, 7L)))) shouldBe Taken
    store.take(claim(table, 2L)) shouldBe Taken
  }

  test("a version that a claim took in its turn is its own, also once its turn is over") {
    val table = registered()
    val key = newKey()
    val turn = WriterEpoch(key, 1L)
    store.announce(turn, Writer).epoch shouldBe 1L
    val mine = claim(table, 0L).copy(epoch = Some(turn))
    store.take(mine) shouldBe Taken

    store.announce(WriterEpoch(key, 2L), Writer).epoch shouldBe 2L

    // The writer whose reply was lost asks again: the commit exists, and it is told so. Were
    // it told that it had no version, it would throw away the bytes of a commit that is made.
    store.take(mine) shouldBe Taken
    store.entry(table, 0L).map(_.tempPath) shouldBe Some(mine.tempPath)
  }

  test("a claim out of its turn is told so, whoever has the version") {
    val table = registered()
    val key = newKey()
    store.announce(WriterEpoch(key, 2L), Writer).epoch shouldBe 2L
    store.take(claim(table, 0L).copy(epoch = Some(WriterEpoch(key, 2L)))) shouldBe Taken

    // Told that the version is taken, the writer would try the next one, to be refused there.
    store.take(claim(table, 0L).copy(epoch = Some(WriterEpoch(key, 1L)))) shouldBe
      EpochNotInForce(Some(2L))
  }

  test("keys do not see each other's epochs") {
    val table = registered()
    val (one, other) = (newKey(), newKey())
    store.announce(WriterEpoch(one, 1L), Writer).epoch shouldBe 1L
    store.announce(WriterEpoch(other, 1L), Writer).epoch shouldBe 1L

    store.announce(WriterEpoch(one, 9L), Writer).epoch shouldBe 9L

    // Two sources that write one table, each under its own lease.
    store.take(claim(table, 0L).copy(epoch = Some(WriterEpoch(other, 1L)))) shouldBe Taken
    store.take(claim(table, 1L).copy(epoch = Some(WriterEpoch(one, 1L)))) shouldBe
      EpochNotInForce(Some(9L))
  }

  test("once a later epoch is announced, no claim under the earlier one takes a version") {
    (1 to Rounds).foreach { _ =>
      val table = registered()
      val key = newKey()
      val earlier = WriterEpoch(key, 1L)
      store.announce(earlier, Writer).epoch shouldBe 1L
      val claims = (0 until Writers).map(v => claim(table, v.toLong).copy(epoch = Some(earlier)))

      // The claims and the announcement of the next epoch, all at once. What the registry has
      // of the table is read as soon as the announcement returns, as the writer that takes the
      // work over reads it.
      val calls = claims.map(Left(_)) :+ Right(WriterEpoch(key, 2L))
      val results = Concurrently.atOnce(calls) {
        case Left(one) => Left(store.take(one))
        case Right(next) =>
          store.announce(next, Writer).epoch shouldBe 2L
          Right(claims.filter(one => store.entry(table, one.version).nonEmpty).map(_.version))
      }

      val seenByTheNext = results.collectFirst { case Right(versions) => versions.toSet }.value
      val taken = claims.zip(results).collect { case (one, Left(Taken)) => one.version }.toSet
      // Every claim was answered one of the two, and the ones that took a version are exactly
      // the ones that the next writer found: none got in behind its back.
      val answers = results.collect { case Left(result) => result }.toSet
      answers.subsetOf(Set[TakeResult](Taken, EpochNotInForce(Some(2L)))) shouldBe true
      taken shouldBe seenByTheNext
    }
  }

  // -------------------------------------------------------------------------------------------
  // A claim that is held to the epochs of other keys as well (ADR-0033 §3)
  // -------------------------------------------------------------------------------------------

  /** A claim under an epoch of a key of its own, held to the first epoch of each of `others`. */
  private def heldTo(table: TableUri, version: Long, own: WriterEpoch, others: String*): Claim =
    claim(table, version).copy(epoch = Some(own), alsoHeldTo = others.map(WriterEpoch(_, 1L)))

  test(
    "a claim that is held to the epochs of other keys takes its version while each is in force"
  ) {
    val table = registered()
    val own = WriterEpoch(newKey(), 5L)
    val (one, other) = (newKey(), newKey())
    Seq(own, WriterEpoch(one, 1L), WriterEpoch(other, 1L)).foreach { epoch =>
      store.announce(epoch, Writer).epoch shouldBe epoch.epoch
    }

    // A compaction under the lease of its table, with the leases of the two sources that write
    // it in its hands.
    store.take(heldTo(table, 0L, own, one, other)) shouldBe Taken
    store.take(heldTo(table, 1L, own, other, one)) shouldBe Taken

    // A run of one of the sources takes its lease, and says so: the compaction lost it.
    store.announce(WriterEpoch(other, 2L), Writer).epoch shouldBe 2L
    val late = heldTo(table, 2L, own, one, other)
    store.take(late) shouldBe OtherEpochNotInForce(WriterEpoch(other, 1L), Some(2L))
    // However often it asks, and at whatever version: an epoch only grows.
    store.take(late) shouldBe OtherEpochNotInForce(WriterEpoch(other, 1L), Some(2L))
    store.take(heldTo(table, 3L, own, one, other)) shouldBe
      OtherEpochNotInForce(WriterEpoch(other, 1L), Some(2L))
    store.entry(table, 2L) shouldBe None
    // Its own epoch is in force all the same, and a claim that is held to that alone, or to
    // the source that it still has, takes the version.
    store.take(heldTo(table, 2L, own, one)) shouldBe Taken
    store.take(claim(table, 3L).copy(epoch = Some(own))) shouldBe Taken
  }

  test("a claim that is held to an epoch that nobody announced takes nothing") {
    val table = registered()
    val own = WriterEpoch(newKey(), 1L)
    val unannounced = newKey()
    store.announce(own, Writer).epoch shouldBe 1L

    store.take(heldTo(table, 0L, own, unannounced)) shouldBe
      OtherEpochNotInForce(WriterEpoch(unannounced, 1L), None)
    store.entry(table, 0L) shouldBe None
  }

  test(
    "of the epochs of a claim that are not in force, the first in the order of the keys is told"
  ) {
    val table = registered()
    val keys = Seq(newKey(), newKey(), newKey()).sorted
    val (first, second, third) = (keys(0), keys(1), keys(2))
    keys.foreach(key => store.announce(WriterEpoch(key, 2L), Writer).epoch shouldBe 2L)
    def lost(key: String) = WriterEpoch(key, 1L)

    // Its own among them, which is told as its own, wherever the claim names it.
    store.take(heldTo(table, 0L, lost(second), first, third)) shouldBe
      OtherEpochNotInForce(lost(first), Some(2L))
    store.take(heldTo(table, 0L, lost(first), second, third)) shouldBe EpochNotInForce(Some(2L))
    store.take(heldTo(table, 0L, lost(third), second)) shouldBe
      OtherEpochNotInForce(lost(second), Some(2L))
    store.entry(table, 0L) shouldBe None
  }

  test("a version that a claim took while every epoch was in force is its own afterwards") {
    val table = registered()
    val own = WriterEpoch(newKey(), 1L)
    val other = newKey()
    store.announce(own, Writer).epoch shouldBe 1L
    store.announce(WriterEpoch(other, 1L), Writer).epoch shouldBe 1L
    val mine = heldTo(table, 0L, own, other)
    store.take(mine) shouldBe Taken

    store.announce(WriterEpoch(other, 2L), Writer).epoch shouldBe 2L

    // The writer whose reply was lost asks again: the commit exists, and it is told so.
    store.take(mine) shouldBe Taken
  }

  test("a claim is held to one epoch of a key, and to those of others only with its own") {
    val table = registered()
    val key = newKey()
    an[IllegalArgumentException] should be thrownBy
      claim(table, 0L).copy(alsoHeldTo = Seq(WriterEpoch(key, 1L)))
    an[IllegalArgumentException] should be thrownBy
      claim(table, 0L).copy(
        epoch = Some(WriterEpoch(key, 1L)),
        alsoHeldTo = Seq(WriterEpoch(key, 2L))
      )
    an[IllegalArgumentException] should be thrownBy heldTo(
      table,
      0L,
      WriterEpoch(key, 1L),
      "a",
      "a"
    )
  }

  test(
    "once a later epoch of a key is announced, no claim held to the earlier one takes a version"
  ) {
    (1 to Rounds).foreach { _ =>
      val table = registered()
      val (own, other) = (newKey(), newKey())
      store.announce(WriterEpoch(own, 1L), Writer).epoch shouldBe 1L
      store.announce(WriterEpoch(other, 1L), Writer).epoch shouldBe 1L
      val claims = (0 until Writers).map(v => heldTo(table, v.toLong, WriterEpoch(own, 1L), other))

      // The claims and the announcement of the next epoch of the other key, all at once: the
      // run of a source that takes its lease from under a compaction, which reads its table as
      // soon as it is answered.
      val calls = claims.map(Left(_)) :+ Right(WriterEpoch(other, 2L))
      val results = Concurrently.atOnce(calls) {
        case Left(one) => Left(store.take(one))
        case Right(next) =>
          store.announce(next, Writer).epoch shouldBe 2L
          Right(claims.filter(one => store.entry(table, one.version).nonEmpty).map(_.version))
      }

      val seenByTheNext = results.collectFirst { case Right(versions) => versions.toSet }.value
      val taken = claims.zip(results).collect { case (one, Left(Taken)) => one.version }.toSet
      val answers = results.collect { case Left(result) => result }.toSet
      answers.subsetOf(
        Set[TakeResult](Taken, OtherEpochNotInForce(WriterEpoch(other, 1L), Some(2L)))
      ) shouldBe true
      taken shouldBe seenByTheNext
    }
  }

  // -------------------------------------------------------------------------------------------
  // The base of a claim (ADR-0026)
  // -------------------------------------------------------------------------------------------

  test("an entry records what its commit may change and the base that it named") {
    val table = registered()
    store.take(claim(table, 0L).copy(base = Some(-1L))) shouldBe Taken
    store.take(claim(table, 1L).copy(changesMetadata = false)) shouldBe Taken

    store.entry(table, 0L).map(e => (e.changesMetadata, e.basedOn)) shouldBe
      Some((Some(true), Some(-1L)))
    store.entry(table, 1L).map(e => (e.changesMetadata, e.basedOn)) shouldBe
      Some((Some(false), None))
  }

  test("a claim with a base takes its version where no commit after the base changes the table") {
    val table = registered()
    inOrder(table, true, false, false)

    val mine = claim(table, 3L).copy(base = Some(0L), changesMetadata = false)
    store.take(mine) shouldBe Taken
    store.entry(table, 3L).flatMap(_.basedOn) shouldBe Some(0L)
    // With no version between the base and the claim, there is nothing to look at.
    store.take(claim(table, 4L).copy(base = Some(3L))) shouldBe Taken
  }

  test("a claim with a base is refused where a commit after it may change the table") {
    val table = registered()
    inOrder(table, true, false, true, false)

    // The first version after the base that may have changed it is the one named.
    store.take(claim(table, 4L).copy(base = Some(0L))) shouldBe ChangedSinceBase(2L)
    store.take(claim(table, 4L).copy(base = Some(1L))) shouldBe ChangedSinceBase(2L)
    store.entry(table, 4L) shouldBe None
    // Shaped again, against the version that changed it or a later one: taken.
    store.take(claim(table, 4L).copy(base = Some(2L))) shouldBe Taken
  }

  test("a version after the base that is not taken may have changed the table") {
    val table = registered()
    inOrder(table, false, false)

    // Version 2 is nobody's yet: what it will change is not known.
    store.take(claim(table, 3L).copy(base = Some(0L))) shouldBe ChangedSinceBase(2L)
    store.entry(table, 3L) shouldBe None
  }

  test("the versions before a table was adopted may have changed it, as far as a claim can tell") {
    val table = newTable()
    store.register(table, 5L, Some("id-of-the-adopted-table")) shouldBe a[Registered]
    store.take(claim(table, 6L).copy(changesMetadata = false)) shouldBe Taken

    // Versions 4 and 5 have no entry: the registry has none from before the adoption.
    store.take(claim(table, 7L).copy(base = Some(3L))) shouldBe ChangedSinceBase(4L)
    store.take(claim(table, 7L).copy(base = Some(5L))) shouldBe Taken
  }

  test("a claim with a base of -1 is held to every version of the table") {
    val table = registered()
    // The creation: there is nothing before version 0.
    store.take(claim(table, 0L).copy(base = Some(-1L))) shouldBe Taken
    // A writer that found no table, and finds one made by another: its creation changed it.
    store.take(claim(table, 1L).copy(base = Some(-1L))) shouldBe ChangedSinceBase(0L)
  }

  test("a claim refused for its base is refused again, and one that took its version owns it") {
    val table = registered()
    inOrder(table, false, true)
    val refused = claim(table, 2L).copy(base = Some(0L))
    store.take(refused) shouldBe ChangedSinceBase(1L)
    store.take(refused) shouldBe ChangedSinceBase(1L)

    // The writer whose reply was lost asks again: the version is its own.
    val taken = claim(table, 2L).copy(base = Some(1L))
    store.take(taken) shouldBe Taken
    store.take(taken) shouldBe Taken
    store.entry(table, 2L).map(_.tempPath) shouldBe Some(taken.tempPath)
  }

  test("a claim on a version that another has is told who has it, whatever its base") {
    val table = registered()
    inOrder(table, false, true)
    val other = claim(table, 2L)
    store.take(other) shouldBe Taken

    // Delta then looks for a conflict with the winner, and tries the next version.
    store.take(claim(table, 2L).copy(base = Some(0L))) match {
      case TakenBy(owner) => owner.tempPath shouldBe other.tempPath
      case unexpected => fail(s"expected the version to be taken, got $unexpected")
    }
  }

  test("a claim that names no base is held to none, and what its commit changes holds others") {
    val table = registered()
    inOrder(table, false)
    // An operator's ALTER, a writer outside a run: taken whatever was committed before it.
    store.take(claim(table, 1L)) shouldBe Taken
    store.take(claim(table, 2L).copy(base = Some(0L))) shouldBe ChangedSinceBase(1L)
  }

  test("a claim under an epoch and a base is held to both, its epoch first") {
    val table = registered()
    val key = newKey()
    val turn = WriterEpoch(key, 1L)
    inOrder(table, false, true)

    store.take(claim(table, 2L).copy(epoch = Some(turn), base = Some(0L))) shouldBe
      EpochNotInForce(None)
    store.announce(turn, Writer).epoch shouldBe 1L
    store.take(claim(table, 2L).copy(epoch = Some(turn), base = Some(0L))) shouldBe
      ChangedSinceBase(1L)
    store.take(claim(table, 2L).copy(epoch = Some(turn), base = Some(1L))) shouldBe Taken
  }

  test("a base is a version before the claim's, or -1") {
    val table = registered()
    an[IllegalArgumentException] should be thrownBy claim(table, 2L).copy(base = Some(2L))
    an[IllegalArgumentException] should be thrownBy claim(table, 2L).copy(base = Some(-2L))
  }

  /** Takes versions 0, 1, … of `table`, each saying whether its commit may change the table. */
  private def inOrder(table: TableUri, changes: Boolean*): Unit =
    changes.zipWithIndex.foreach { case (changing, version) =>
      store.take(claim(table, version.toLong).copy(changesMetadata = changing)) shouldBe Taken
    }

  private def registered(): TableUri = {
    val table = newTable()
    store.register(table, Registration.NotYetCreated, deltaTableId = None) shouldBe a[Registered]
    table
  }

  /** The registration that a call made, or a failed test if it made none. */
  private def registrationBy(result: RegisterResult): Registration = result match {
    case Registered(registration) => registration
    case other => fail(s"expected a new registration, got $other")
  }

  private def generationOf(table: TableUri): Long = store.registration(table).value.generation

  /** A claim by a writer that read the registration of `table` just now. */
  private def claim(table: TableUri, version: Long): Claim =
    CoordinationStoreContract.claim(store, table, version)

  implicit private class Defined[A](option: Option[A]) {

    /** The value, or a failed test. */
    def value: A = option.getOrElse(fail("expected a value, found None"))
  }
}

object CoordinationStoreContract {

  private val Writers = 16

  /** How many times the race of claims and an announcement is run. */
  private val Rounds = 20

  /**
   * The run of every claim of these tests that does not say another, and the one that announces
   * the epochs that they name: an epoch is of the run that announced it.
   */
  val Writer: UUID = UUID.randomUUID()

  /** A key of epochs that no other test uses. */
  def newKey(): String = s"contract.${UUID.randomUUID()}/bronze"

  /**
   * A table no other test uses. A store never looks at what a key says, so these tests need no
   * directory behind it; the keys of real paths are `TableIdentitySpec`'s subject.
   */
  def newTable(): TableUri = new TableUri(s"file:/contract/${UUID.randomUUID()}")

  /** A generation that no registration has: the one of a claim on a table that has none. */
  private val NoGeneration = 0L

  /**
   * A claim on `version` with a temporary path of its own, as each write attempt has, by a
   * writer that read the registration of `table` in `store` just now.
   */
  def claim(store: CoordinationStore, table: TableUri, version: Long): Claim =
    Claim(
      table,
      version,
      tempPath = f".tmp/$version%020d.json.${UUID.randomUUID()}",
      writerInstance = "host:1:app",
      runId = Some(Writer),
      generation = store.registration(table).map(_.generation).getOrElse(NoGeneration)
    )
}
