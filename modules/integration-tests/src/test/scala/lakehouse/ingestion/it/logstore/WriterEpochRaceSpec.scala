package lakehouse.ingestion.it.logstore

import java.sql.Connection
import java.util.concurrent.Executors

import scala.annotation.tailrec
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.Using

import lakehouse.ingestion.it.support.{BootstrappedPostgres, CoordinationSchema, CoordinationStores}
import lakehouse.ingestion.logstore.coordination.CoordinationStoreContract.{
  claim,
  newKey,
  newTable,
  Writer
}
import lakehouse.ingestion.logstore.coordination.{
  PostgresCoordinationStore,
  RegisterResult,
  Registration,
  TableUri,
  TakeResult,
  WriterEpoch
}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The claim of a version under an epoch against the announcement of the next epoch, when the
 * two meet in the database (ADR-0019).
 *
 * A run that takes the lease of a source over announces its epoch and then asks the tables what
 * the run before it wrote. What it is answered must hold: a commit of the run before either is
 * recorded when the announcement returns, where the question finds it, or is never taken. That
 * is so only if a claim and an announcement of one key exclude each other, in whichever order
 * they arrive.
 *
 * Both orders are forced here, and nothing is simulated: the statements are held where they
 * meet by real transactions that are left open, and what waits is read from
 * `pg_stat_activity`. With the lock taken out of the claim, the tests of the two orders fail.
 * The contract of the store has the same race as it comes, many times over
 * (`CoordinationStoreContract`).
 */
final class WriterEpochRaceSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private lazy val pg = BootstrappedPostgres.start()

  // A statement that waits for a lock here is let wait: the tests end the wait themselves.
  private lazy val store = new PostgresCoordinationStore(
    CoordinationStores.settings(
      pg.jdbcUrl(CoordinationSchema.Database),
      pg,
      statementTimeout = 30.seconds
    )
  )

  private val background = Executors.newCachedThreadPool()
  implicit private val threads: ExecutionContext = ExecutionContext.fromExecutor(background)

  private val Patience = 20.seconds

  override def beforeAll(): Unit = CoordinationSchema.migrate(pg): Unit

  override def afterAll(): Unit =
    try background.shutdownNow(): Unit
    finally
      try store.close()
      finally pg.stop()

  test("an announcement waits for a claim under the epoch before it, and then finds its commit") {
    val (table, key) = (registered(), newKey())
    store.announce(WriterEpoch(key, 1L), Writer).epoch shouldBe 1L
    val zombie = claim(store, table, 0L).copy(epoch = Some(WriterEpoch(key, 1L)))

    // The claim of the run that lost its lease is held in the middle: it has read its epoch,
    // which is still in force, and its INSERT waits for another writer's claim of the version.
    val (taking, announcing) = Using.resource(inFlightClaim(table, 0L, ".tmp/in-flight")) { other =>
      val taking = Future(store.take(zombie))
      eventually(waitingForLock() == 1)

      // The run that took the lease over announces its epoch, and reads the registry the
      // moment it is answered, as it asks its table.
      val announcing = Future {
        val inForce = store.announce(WriterEpoch(key, 2L), Writer).epoch
        (inForce, store.latestEntry(table).map(_.tempPath))
      }
      eventually(waitingForLock() == 2)
      taking.isCompleted shouldBe false
      announcing.isCompleted shouldBe false

      // The other writer gives the version up, and the claim that waited for it takes it.
      other.rollback()
      (taking, announcing)
    }

    Await.result(taking, Patience) shouldBe TakeResult.Taken
    // The announcement returned after the commit was recorded: the run that asked found it.
    Await.result(announcing, Patience) shouldBe ((2L, Some(zombie.tempPath)))
    // And nothing more of the earlier epoch is taken.
    store.take(claim(store, table, 1L).copy(epoch = Some(WriterEpoch(key, 1L)))) shouldBe
      TakeResult.EpochNotInForce(Some(2L))
    epochOfEntry(table, 0L) shouldBe Some((key, 1L))
  }

  test("a claim that meets the announcement of the next epoch in flight waits, and is refused") {
    val (table, key) = (registered(), newKey())
    store.announce(WriterEpoch(key, 1L), Writer).epoch shouldBe 1L
    val zombie = claim(store, table, 0L).copy(epoch = Some(WriterEpoch(key, 1L)))

    val taking = Using.resource(inFlightAnnouncement(WriterEpoch(key, 2L))) { next =>
      // The epoch that the claim names may yet be the one in force: it can neither take its
      // version nor be refused.
      val taking = Future(store.take(zombie))
      eventually(waitingForLock() == 1)
      taking.isCompleted shouldBe false
      store.entry(table, 0L) shouldBe None

      next.commit()
      taking
    }

    Await.result(taking, Patience) shouldBe TakeResult.EpochNotInForce(Some(2L))
    store.entry(table, 0L) shouldBe None
    // The run that announced takes the version.
    store.take(claim(store, table, 0L).copy(epoch = Some(WriterEpoch(key, 2L)))) shouldBe
      TakeResult.Taken
  }

  /** Two keys, in the order in which a claim that is held to both locks them. */
  private def twoKeysInOrder(): (String, String) = {
    val Seq(first, second) = Seq(newKey(), newKey()).sorted: @unchecked
    (first, second)
  }

  test(
    "a claim held to the epoch of another key, its own locked, waits for the announcement " +
      "of the other and is refused; and an announcement of its own waits for it, and no more"
  ) {
    // Its own key first in the order of the keys, by the choice of the test and not by chance
    // (P11.10 c): the claim has locked the row of its own, and waits at that of the source.
    val (own, source) = twoKeysInOrder()
    val table = registered()
    store.announce(WriterEpoch(own, 1L), Writer).epoch shouldBe 1L
    store.announce(WriterEpoch(source, 1L), Writer).epoch shouldBe 1L
    // A compaction under the lease of its table, which holds the lease of a source for its
    // commit (ADR-0033 §3).
    val compaction = claim(store, table, 0L)
      .copy(epoch = Some(WriterEpoch(own, 1L)), alsoHeldTo = Seq(WriterEpoch(source, 1L)))

    // A run of the source that took its lease announces its epoch, and the claim meets it in
    // flight: the epoch of the source that it names may yet be the one in force.
    val (taking, ofItsOwn) = Using.resource(inFlightAnnouncement(WriterEpoch(source, 2L))) { next =>
      val taking = Future(store.take(compaction))
      eventually(waitingForLock() == 1)
      taking.isCompleted shouldBe false
      store.entry(table, 0L) shouldBe None

      // An announcement of its own key waits for the claim, which waits for the other: a
      // chain, and no ring.
      val ofItsOwn = Future(store.announce(WriterEpoch(own, 2L), Writer).epoch)
      eventually(waitingForLock() == 2)
      ofItsOwn.isCompleted shouldBe false

      next.commit()
      (taking, ofItsOwn)
    }

    Await.result(taking, Patience) shouldBe
      TakeResult.OtherEpochNotInForce(WriterEpoch(source, 1L), Some(2L))
    Await.result(ofItsOwn, Patience) shouldBe 2L
    store.entry(table, 0L) shouldBe None
  }

  test("a claim that is refused for the first of its keys locks no key after it") {
    // The key of the source first in the order: the claim waits at it with nothing locked.
    val (source, own) = twoKeysInOrder()
    val table = registered()
    store.announce(WriterEpoch(own, 1L), Writer).epoch shouldBe 1L
    store.announce(WriterEpoch(source, 1L), Writer).epoch shouldBe 1L
    val compaction = claim(store, table, 0L)
      .copy(epoch = Some(WriterEpoch(own, 1L)), alsoHeldTo = Seq(WriterEpoch(source, 1L)))

    // The row of its own key is held by an announcement in flight for as long as the test
    // says: a claim that went on to lock it would wait there.
    Using.resource(inFlightAnnouncement(WriterEpoch(own, 2L))) { ofItsOwn =>
      val taking = Using.resource(inFlightAnnouncement(WriterEpoch(source, 2L))) { next =>
        val taking = Future(store.take(compaction))
        eventually(waitingForLock() == 1)
        taking.isCompleted shouldBe false
        next.commit()
        taking
      }
      Await.result(taking, Patience) shouldBe
        TakeResult.OtherEpochNotInForce(WriterEpoch(source, 1L), Some(2L))
      ofItsOwn.rollback()
    }
    store.entry(table, 0L) shouldBe None
  }

  test("an announcement of a key that a claim in flight is held to waits for it, and finds it") {
    val (table, own, source) = (registered(), newKey(), newKey())
    store.announce(WriterEpoch(own, 1L), Writer).epoch shouldBe 1L
    store.announce(WriterEpoch(source, 1L), Writer).epoch shouldBe 1L
    val compaction = claim(store, table, 0L)
      .copy(epoch = Some(WriterEpoch(own, 1L)), alsoHeldTo = Seq(WriterEpoch(source, 1L)))

    // The claim has read both epochs, in force, and its INSERT waits for another writer's.
    val (taking, announcing) = Using.resource(inFlightClaim(table, 0L, ".tmp/in-flight")) { other =>
      val taking = Future(store.take(compaction))
      eventually(waitingForLock() == 1)

      // The run of the source that took its lease announces, and reads the registry the moment
      // it is answered.
      val announcing = Future {
        val inForce = store.announce(WriterEpoch(source, 2L), Writer).epoch
        (inForce, store.latestEntry(table).map(_.tempPath))
      }
      eventually(waitingForLock() == 2)
      announcing.isCompleted shouldBe false

      other.rollback()
      (taking, announcing)
    }

    Await.result(taking, Patience) shouldBe TakeResult.Taken
    // The commit of the compaction was recorded before the run of the source was answered.
    Await.result(announcing, Patience) shouldBe ((2L, Some(compaction.tempPath)))
    // Its entry says the epoch of its own run, and none of the others.
    epochOfEntry(table, 0L) shouldBe Some((own, 1L))
  }

  test("a claim that waited for an announcement that is called off takes its version") {
    val (table, key) = (registered(), newKey())
    store.announce(WriterEpoch(key, 1L), Writer).epoch shouldBe 1L
    val mine = claim(store, table, 0L).copy(epoch = Some(WriterEpoch(key, 1L)))

    val taking = Using.resource(inFlightAnnouncement(WriterEpoch(key, 2L))) { next =>
      val taking = Future(store.take(mine))
      eventually(waitingForLock() == 1)

      next.rollback()
      taking
    }

    Await.result(taking, Patience) shouldBe TakeResult.Taken
    store.announce(WriterEpoch(key, 1L), Writer).epoch shouldBe 1L
  }

  test("claims under one epoch do not wait for each other, nor does a claim under none") {
    val (held, free, key) = (registered(), registered(), newKey())
    store.announce(WriterEpoch(key, 1L), Writer).epoch shouldBe 1L
    val turn = Some(WriterEpoch(key, 1L))

    // One claim of the key is in flight, with the row of its epoch locked.
    Using.resource(inFlightClaim(held, 0L, ".tmp/in-flight")) { other =>
      val waiting = Future(store.take(claim(store, held, 0L).copy(epoch = turn)))
      eventually(waitingForLock() == 1)

      // Two sources of one table, or the quarantine of a batch and its data: they go on.
      store.take(claim(store, free, 0L).copy(epoch = turn)) shouldBe TakeResult.Taken
      store.take(claim(store, free, 1L)) shouldBe TakeResult.Taken
      waiting.isCompleted shouldBe false

      other.commit()
      Await.result(waiting, Patience) shouldBe a[TakeResult.TakenBy]
    }
  }

  test("an announcement that changes nothing has waited for the claims in flight all the same") {
    val (table, key) = (registered(), newKey())
    store.announce(WriterEpoch(key, 3L), Writer).epoch shouldBe 3L
    val mine = claim(store, table, 0L).copy(epoch = Some(WriterEpoch(key, 3L)))

    val (taking, announcing) = Using.resource(inFlightClaim(table, 0L, ".tmp/in-flight")) { other =>
      val taking = Future(store.take(mine))
      eventually(waitingForLock() == 1)
      // A run that is told again what it announced, or an earlier epoch that comes late.
      val announcing = Future {
        val inForce = store.announce(WriterEpoch(key, 2L), Writer).epoch
        (inForce, store.entry(table, 0L).map(_.tempPath))
      }
      eventually(waitingForLock() == 2)

      other.rollback()
      (taking, announcing)
    }

    Await.result(taking, Patience) shouldBe TakeResult.Taken
    Await.result(announcing, Patience) shouldBe ((3L, Some(mine.tempPath)))
  }

  // ---------------------------------------------------------------------------------------------

  private def registered(): TableUri = {
    val table = newTable()
    store.register(table, Registration.NotYetCreated, None) shouldBe a[RegisterResult.Registered]
    table
  }

  /**
   * A claim on `version` in a transaction that is still open: what another writer's INSERT looks
   * like for the instant between its execution and its commit. The caller commits or rolls back.
   */
  private def inFlightClaim(table: TableUri, version: Long, tempPath: String): Connection = {
    val other = pg.connect(CoordinationSchema.CommitPathRole, CoordinationSchema.Database)
    other.setAutoCommit(false)
    Using.resource(
      other.prepareStatement(
        """INSERT INTO delta_coordination.commit_entry
          |  (table_uri, version, temp_path, writer_instance, generation, changes_metadata)
          |SELECT table_uri, ?, ?, 'another-writer', generation, false
          |FROM delta_coordination.coordinated_table WHERE table_uri = ?""".stripMargin
      )
    ) { statement =>
      statement.setLong(1, version)
      statement.setString(2, tempPath)
      statement.setString(3, table.value)
      statement.executeUpdate() shouldBe 1
    }
    other
  }

  /**
   * The announcement of an epoch in a transaction that is still open, by the statement that the
   * store announces with and as the role that it runs as: what an announcement looks like for
   * the instant between its execution and its commit. The caller commits or rolls back.
   */
  private def inFlightAnnouncement(epoch: WriterEpoch): Connection = {
    val announcer = pg.connect(CoordinationSchema.CommitPathRole, CoordinationSchema.Database)
    announcer.setAutoCommit(false)
    Using.resource(
      announcer.prepareStatement(
        """INSERT INTO delta_coordination.writer_epoch AS held (epoch_key, epoch, announced_by)
          |VALUES (?, ?, ?)
          |ON CONFLICT (epoch_key) DO UPDATE
          |   SET epoch = EXCLUDED.epoch, announced_at = now(), announced_by = EXCLUDED.announced_by
          | WHERE held.epoch < EXCLUDED.epoch""".stripMargin
      )
    ) { statement =>
      statement.setString(1, epoch.key)
      statement.setLong(2, epoch.epoch)
      statement.setObject(3, Writer)
      statement.executeUpdate() shouldBe 1
    }
    announcer
  }

  /** The epoch that the entry of a version says it was taken under, as the audit trail has it. */
  private def epochOfEntry(table: TableUri, version: Long): Option[(String, Long)] =
    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
      Using.resource(
        c.prepareStatement(
          "SELECT epoch_key, epoch FROM delta_coordination.commit_entry " +
            "WHERE table_uri = ? AND version = ? AND epoch_key IS NOT NULL"
        )
      ) { statement =>
        statement.setString(1, table.value)
        statement.setLong(2, version)
        Using.resource(statement.executeQuery()) { rows =>
          Option.when(rows.next())((rows.getString(1), rows.getLong(2)))
        }
      }
    }

  /** How many sessions of the store are waiting for a lock, seen by the superuser. */
  private def waitingForLock(): Int =
    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { observer =>
      Using.resource(
        observer.prepareStatement(
          "SELECT count(*) FROM pg_stat_activity WHERE application_name = ? AND wait_event_type = 'Lock'"
        )
      ) { statement =>
        statement.setString(1, PostgresCoordinationStore.ApplicationName)
        Using.resource(statement.executeQuery()) { rows =>
          rows.next()
          rows.getInt(1)
        }
      }
    }

  private def eventually(condition: => Boolean): Unit = {
    @tailrec
    def poll(deadline: Deadline): Unit =
      if (!condition) {
        if (deadline.isOverdue()) fail("the condition did not become true in time")
        Thread.sleep(25)
        poll(deadline)
      }
    poll(Patience.fromNow)
  }
}
