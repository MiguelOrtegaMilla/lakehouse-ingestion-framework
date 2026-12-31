package lakehouse.ingestion.logstore

import java.io.IOException
import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.{FileAlreadyExistsException, Files}
import java.util.UUID

import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.logstore.CommitContext.Expected
import lakehouse.ingestion.logstore.coordination.FaultyCoordinationStore._
import lakehouse.ingestion.logstore.coordination._
import lakehouse.ingestion.logstore.storage.{
  LocalLogStorage,
  LogStorage,
  LogStorageSpec,
  PublishResult
}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The write path of `PostgresLogStore` (ADR-0004 §3.2), through the method Delta calls, on a
 * real table directory.
 *
 * The table and its coordination store are `LakeFixture`'s. The scenarios named F1 to F17 are
 * those of ADR-0004 §7.1; the integration tests repeat them against a real PostgreSQL whose
 * connection is cut.
 */
final class PostgresLogStoreWriteSpec extends AnyFunSuite with Matchers with LakeFixture {

  import LakeFixture._
  import PostgresLogStoreWriteSpec._

  // ---------------------------------------------------------------------------------------------
  // A commit without incident
  // ---------------------------------------------------------------------------------------------

  test("the first commit registers the table with its id, and leaves a complete entry") {
    val lake = new Lake

    lake.commit(0)(Creation)

    saidBy(lake.memory.registration(lake.table)) shouldBe
      Some((Registration.NotYetCreated, Some(TableId), None))
    lake.committed(0) shouldBe Creation
    val entry = lake.entry(0).value
    entry.complete shouldBe true
    entry.tempPath should fullyMatch regex """\.tmp/00000000000000000000\.json\.[0-9a-f-]{36}"""
    // The commit is its temporary file, under a second name.
    Files.isSameFile(lake.tempOf(entry), lake.commitFile(0)) shouldBe true
  }

  test("later commits take their versions in the registered table") {
    val lake = new Lake().withCommits(last = 2)

    lake.committed(2) shouldBe append(2)
    (0L to 2L).map(lake.entry(_).value.complete) shouldBe Seq(true, true, true)
    lake.memory.registration(lake.table).value.deltaTableId shouldBe Some(TableId)
    // One registration, when the table was created; one claim and one acknowledgement a commit.
    lake.store.calls.count(_ == Register) shouldBe 1
    lake.store.calls.count(_ == Take) shouldBe 3
    lake.store.calls.count(_ == Complete) shouldBe 3
  }

  test("an entry says who wrote it: host, process and Spark application") {
    val lake = new Lake
    val inAnApplication = new Configuration(conf)
    inAnApplication.set("spark.app.id", "local-1763200000000")

    lake.commit(0)(Creation)
    lake.commit(1, LogStores.over(lake.store, conf = inAnApplication))(append(1))

    val pid = ProcessHandle.current().pid()
    lake.entry(0).value.writerInstance should fullyMatch regex s"[^:]+:$pid:no-spark-app"
    lake.entry(1).value.writerInstance should fullyMatch regex s"[^:]+:$pid:local-1763200000000"
  }

  test("the table's id is read only from a metaData action that begins with it") {
    DeltaTableId.in(Creation) shouldBe Some(TableId)
    DeltaTableId.in(append(1)) shouldBe None
    // Not Delta's layout: no guess is made.
    DeltaTableId.in(Seq(s"""{"metaData":{"name":"orders","id":"$TableId"}}""")) shouldBe None
    DeltaTableId.in(
      Seq(s"""{"add":{"path":"{\\"metaData\\":{\\"id\\":\\"$TableId\\"}}"}}""")
    ) shouldBe None
  }

  // ---------------------------------------------------------------------------------------------
  // A version that is taken
  // ---------------------------------------------------------------------------------------------

  test("a version whose file is in the log is taken, and nothing is asked or written") {
    val lake = new Lake().withCommits(last = 1)
    val callsBefore = lake.store.calls.size
    val tempsBefore = lake.temps

    val taken = the[FileAlreadyExistsException] thrownBy lake.commit(1)(append(99))

    // java.nio's, the only one Delta answers by trying the next version.
    taken.getClass shouldBe classOf[FileAlreadyExistsException]
    lake.committed(1) shouldBe append(1)
    lake.store.calls.size shouldBe callsBefore
    lake.temps shouldBe tempsBefore
  }

  test("a version whose entry is another writer's is taken, before its file appears") {
    val lake = new Lake().withCommits(last = 0)
    val another = lake.claimBy("another-writer", version = 1)
    lake.memory.take(another) shouldBe TakeResult.Taken
    val tempsBefore = lake.temps

    val taken = the[FileAlreadyExistsException] thrownBy lake.commit(1)(append(1))

    taken.getClass shouldBe classOf[FileAlreadyExistsException]
    lake.entry(1).value.tempPath shouldBe another.tempPath
    Files.exists(lake.commitFile(1)) shouldBe false
    // The temporary file of the writer that lost is of no use to anybody.
    lake.temps shouldBe tempsBefore
  }

  // ---------------------------------------------------------------------------------------------
  // What the registry refuses
  // ---------------------------------------------------------------------------------------------

  test("F12: a commit to a table that is not registered is refused, and leaves nothing") {
    val lake = new Lake
    // A table that was created without this LogStore.
    Files.write(lake.commitFile(0), Creation.asJava)

    val refused = the[TableNotRegisteredException] thrownBy lake.commit(1)(append(1))

    refused.table shouldBe lake.table
    refused shouldBe a[WriteRefusedException]
    Files.exists(lake.commitFile(1)) shouldBe false
    lake.temps shouldBe empty
    lake.memory.registration(lake.table) shouldBe None
    lake.entry(1) shouldBe None
  }

  test("a tainted table refuses writes, and says why") {
    val lake = new Lake().withCommits(last = 0)
    lake.memory.taint(lake.table, "commit 7 has no entry")
    val tempsBefore = lake.temps

    val refused = the[TableTaintedException] thrownBy lake.commit(1)(append(1))

    refused.reason shouldBe "commit 7 has no entry"
    Files.exists(lake.commitFile(1)) shouldBe false
    lake.temps shouldBe tempsBefore
    lake.entry(1) shouldBe None
  }

  // ---------------------------------------------------------------------------------------------
  // A writer that commits under an epoch (ADR-0019)
  // ---------------------------------------------------------------------------------------------

  test("a commit under the epoch in force is written, and one under none is written as before") {
    val lake = new Lake().withCommits(last = 0)
    val turn = WriterEpoch("sales.orders/bronze", 4L)
    val run = CommitContext.forRun(UUID.randomUUID(), turn)
    lake.memory.announce(turn, run.runId).epoch shouldBe 4L

    run.attribute(lake.commit(1)(append(1)))
    // Outside any context, and inside one that names no epoch: an operator's OPTIMIZE, a
    // writer that no lease numbers. They are held to no epoch, whatever is in force.
    lake.commit(2)(append(2))
    CommitContext.forRun(UUID.randomUUID()).attribute(lake.commit(3)(append(3)))

    (1L to 3L).map(lake.committed) shouldBe (1L to 3L).map(append)
    (1L to 3L).map(lake.entry(_).value.complete) shouldBe Seq(true, true, true)
    lake.entry(1).value.runId shouldBe Some(run.runId)
  }

  test("a commit under an epoch that a later one replaced is refused, once, and leaves nothing") {
    val lake = new Lake().withCommits(last = 0)
    val lost = WriterEpoch("sales.orders/bronze", 4L)
    val zombie = CommitContext.forRun(UUID.randomUUID(), lost)
    lake.memory.announce(lost, zombie.runId).epoch shouldBe 4L
    zombie.attribute(lake.commit(1)(append(1)))
    // Another run takes the work over, and says so before it asks the table anything.
    val holder = CommitContext.forRun(UUID.randomUUID(), WriterEpoch("sales.orders/bronze", 5L))
    lake.memory.announce(WriterEpoch("sales.orders/bronze", 5L), holder.runId).epoch shouldBe 5L
    val (tempsBefore, takesBefore) = (lake.temps, lake.store.calls.count(_ == Take))

    val refused = the[EpochNotInForceException] thrownBy zombie.attribute(lake.commit(2)(append(2)))

    refused.table shouldBe lake.table
    (refused.version, refused.epoch, refused.inForce) shouldBe ((2L, lost, Some(5L)))
    refused.ofAnotherKey shouldBe false
    refused.getMessage should include("commits under epoch 4 of sales.orders/bronze")
    refused.getMessage should include("the epoch in force is 5")
    // Not the exception that Delta answers by trying the next version, nor a refusal of the
    // table: the table is fine, and its writer is not.
    refused should not be a[FileAlreadyExistsException]
    refused should not be a[WriteRefusedException]
    // It is an answer of the store, and not a step that failed: it is asked once.
    lake.store.calls.count(_ == Take) - takesBefore shouldBe 1
    Files.exists(lake.commitFile(2)) shouldBe false
    lake.entry(2) shouldBe None
    lake.temps shouldBe tempsBefore
    // And it is not counted as a version lost to another writer.
    zombie.contention shouldBe 0L

    // The run that has the turn writes the version, and the table goes on.
    holder.attribute(lake.commit(2)(append(2)))
    lake.entry(2).value.runId shouldBe Some(holder.runId)
  }

  test("a commit under the epoch in force of another run is refused: an epoch is of one writer") {
    val lake = new Lake().withCommits(last = 0)
    val turn = WriterEpoch("sales.orders/bronze", 3L)
    // The writer of a control plane of before, and one that another control plane numbered
    // alike: its announcement was answered that the epoch is another's, and it went on.
    val first = CommitContext.forRun(UUID.randomUUID(), turn)
    val alike = CommitContext.forRun(UUID.randomUUID(), turn)
    lake.memory.announce(turn, first.runId).isOf(turn, first.runId) shouldBe true
    lake.memory.announce(turn, alike.runId).isOf(turn, alike.runId) shouldBe false
    val (tempsBefore, takesBefore) = (lake.temps, lake.store.calls.count(_ == Take))

    val refused = the[EpochNotInForceException] thrownBy alike.attribute(lake.commit(1)(append(1)))

    (refused.version, refused.epoch, refused.inForce) shouldBe ((1L, turn, Some(3L)))
    refused.ofAnotherKey shouldBe false
    refused.ofAnotherWriter shouldBe Some(Some(first.runId))
    refused.getMessage should include("commits under epoch 3 of sales.orders/bronze")
    refused.getMessage should include(
      s"that epoch is in force as the epoch of another writer, the run ${first.runId}, " +
        "which announced it"
    )
    refused.getMessage should not include "the epoch in force is 3"
    refused.getMessage should include("this writer never had the turn under it")
    refused.getMessage should not include "has lost"
    // An answer, asked once, that leaves nothing; and no version lost to another writer.
    lake.store.calls.count(_ == Take) - takesBefore shouldBe 1
    lake.entry(1) shouldBe None
    lake.temps shouldBe tempsBefore
    alike.contention shouldBe 0L
    // The writer whose epoch it is commits.
    first.attribute(lake.commit(1)(append(1)))
    lake.entry(1).value.runId shouldBe Some(first.runId)

    // The same for an epoch of another key that a writer holds its commits to: a compaction
    // that took for its own the number of the lease of a source that another run announced.
    val own = WriterEpoch("compaction:file:/lake/bronze/orders", 1L)
    val compaction = CommitContext.forRun(UUID.randomUUID(), own, Seq(turn))
    lake.memory.announce(own, compaction.runId).isOf(own, compaction.runId) shouldBe true
    val held =
      the[EpochNotInForceException] thrownBy compaction.attribute(lake.commit(2)(append(2)))
    (held.epoch, held.ofAnotherKey, held.ofAnotherWriter) shouldBe
      ((turn, true, Some(Some(first.runId))))
    held.getMessage should include("held it to epoch 3 of sales.orders/bronze as well")
    lake.entry(2) shouldBe None
    // And for an epoch that was announced before the store kept who announces one.
    new EpochNotInForceException(
      lake.table,
      2L,
      turn,
      Some(3L),
      false,
      Some(None)
    ).getMessage should
      include(
        "that epoch is in force as the epoch of another writer, which announced it before " +
          "the store kept who announces one. An epoch is of the run that announced it"
      )
  }

  test(
    "a commit under an epoch that was never announced is refused: a writer says its turn first"
  ) {
    val lake = new Lake().withCommits(last = 0)
    val unannounced =
      CommitContext.forRun(UUID.randomUUID(), WriterEpoch("sales.returns/bronze", 1L))

    val refused =
      the[EpochNotInForceException] thrownBy unannounced.attribute(lake.commit(1)(append(1)))

    refused.inForce shouldBe None
    refused.getMessage should include("no epoch of that key was announced")
    lake.entry(1) shouldBe None
  }

  test("a commit held to the epoch of another key is refused once that one is replaced") {
    val lake = new Lake().withCommits(last = 0)
    val turn = WriterEpoch("compaction:file:/lake/silver/orders", 2L)
    val source = WriterEpoch("sales.orders/silver", 6L)
    // A compaction that holds the lease of the source that writes what it compacts.
    val compaction = CommitContext.forRun(UUID.randomUUID(), turn, Seq(source))
    lake.memory.announce(turn, compaction.runId).epoch shouldBe 2L
    lake.memory.announce(source, compaction.runId).epoch shouldBe 6L
    compaction.attribute(lake.commit(1)(append(1)))
    lake.entry(1).value.runId shouldBe Some(compaction.runId)

    // A run of the source takes its lease, and says so before it asks the table anything.
    lake.memory
      .announce(WriterEpoch("sales.orders/silver", 7L), UUID.randomUUID())
      .epoch shouldBe 7L
    val (tempsBefore, takesBefore) = (lake.temps, lake.store.calls.count(_ == Take))

    val refused =
      the[EpochNotInForceException] thrownBy compaction.attribute(lake.commit(2)(append(2)))

    // For the epoch of the source, and not for its own, which is in force: the message says
    // that the commit was held to it, and not that the compaction commits under it.
    (refused.version, refused.epoch, refused.inForce) shouldBe ((2L, source, Some(7L)))
    refused.ofAnotherKey shouldBe true
    refused.getMessage should include("held it to epoch 6 of sales.orders/silver as well")
    refused.getMessage should include("the epoch in force is 7")
    refused.getMessage should not include "commits under epoch 6"
    refused should not be a[FileAlreadyExistsException]
    lake.store.calls.count(_ == Take) - takesBefore shouldBe 1
    lake.entry(2) shouldBe None
    lake.temps shouldBe tempsBefore
    compaction.contention shouldBe 0L
    // The compaction, under the same lease of its table and no lease of the source, commits.
    CommitContext.forRun(compaction.runId, turn).attribute(lake.commit(2)(append(2)))
  }

  test("a table is not made by a writer out of its turn") {
    val lake = new Lake
    lake.memory
      .announce(WriterEpoch("sales.orders/bronze", 2L), UUID.randomUUID())
      .epoch shouldBe 2L
    val zombie = CommitContext.forRun(UUID.randomUUID(), WriterEpoch("sales.orders/bronze", 1L))

    an[EpochNotInForceException] should be thrownBy zombie.attribute(lake.commit(0)(Creation))

    Files.exists(lake.commitFile(0)) shouldBe false
    lake.entry(0) shouldBe None
    lake.temps shouldBe empty
  }

  test("F15: a version taken in its turn while the reply was lost is committed, turn over or not") {
    val lake = new Lake().withCommits(last = 0)
    val turn = WriterEpoch("sales.orders/bronze", 1L)
    val run = CommitContext.forRun(UUID.randomUUID(), turn)
    lake.memory.announce(turn, run.runId).epoch shouldBe 1L
    // The INSERT lands and its reply does not; before the writer asks again, another run has
    // taken the work over. The commit exists: it is published, and its bytes are not thrown
    // away, which would leave a version that nothing could publish.
    lake.store.failNext(
      Take,
      ReplyLostAnd { () =>
        lake.memory.announce(WriterEpoch("sales.orders/bronze", 2L), UUID.randomUUID()): Unit
      }
    )

    run.attribute(lake.commit(1)(append(1)))

    lake.committed(1) shouldBe append(1)
    lake.entry(1).value.complete shouldBe true
    lake.store.calls.count(_ == Take) shouldBe 3 // the creation, and this commit twice
  }

  // ---------------------------------------------------------------------------------------------
  // What a commit may change, and the base that it names (ADR-0026)
  // ---------------------------------------------------------------------------------------------

  test("every entry says whether its commit may change the metadata or the protocol") {
    val lake = new Lake().withCommits(last = 1)
    val withRowTracking = Seq(
      """{"commitInfo":{"operation":"WRITE"}}""",
      """{"txn":{"appId":"sales.orders","version":2}}""",
      """{"domainMetadata":{"domain":"delta.rowTracking","configuration":"{}","removed":false}}""",
      """{"add":{"path":"part-2.parquet","dataChange":true}}"""
    )
    lake.commit(2)(withRowTracking)
    lake.commit(3)(append(3) :+ """{"metaData":{"id":"5a0d1a66","configuration":{}}}""")
    lake.commit(4)(append(4) :+ """{"protocol":{"minReaderVersion":3,"minWriterVersion":7}}""")
    lake.commit(5)(append(5) :+ """{"anActionOfALaterDelta":{}}""")

    (0L to 5L).map(lake.entry(_).value.changesMetadata) shouldBe
      Seq(true, false, false, true, true, true).map(Some(_))
    // Written as they were given, whatever they say.
    lake.committed(2) shouldBe withRowTracking
    (0L to 5L).map(lake.entry(_).value.basedOn) shouldBe Seq.fill(6)(None)
  }

  test("a commit that names its base is written where nothing after the base changed the table") {
    val lake = new Lake
    val run = CommitContext.forRun(UUID.randomUUID())

    run.basedOn(lake.location, -1L)(lake.commit(0)(Creation))
    lake.commit(1)(append(1))
    lake.commit(2)(append(2))
    run.basedOn(lake.location, 0L)(lake.commit(3)(append(3)))

    lake.committed(3) shouldBe append(3)
    lake.entry(0).value.basedOn shouldBe Some(-1L)
    lake.entry(3).value.basedOn shouldBe Some(0L)
    lake.entry(3).value.runId shouldBe Some(run.runId)
  }

  test("a commit whose base is before a change of the table is refused, once, and leaves nothing") {
    val lake = new Lake().withCommits(last = 1)
    // Another writer adds a column after this one shaped its rows against version 1.
    lake.commit(2)(append(2) :+ """{"metaData":{"id":"5a0d1a66","configuration":{}}}""")
    val run = CommitContext.forRun(UUID.randomUUID())
    val (tempsBefore, takesBefore) = (lake.temps, lake.store.calls.count(_ == Take))

    val refused =
      the[TableChangedSinceBaseException] thrownBy run.basedOn(lake.location, 1L)(
        lake.commit(3)(append(3))
      )

    refused.table shouldBe lake.table
    (refused.version, refused.base, refused.changedAt) shouldBe ((3L, 1L, 2L))
    refused.getMessage should include("shaped against version 1")
    refused.getMessage should include("the commit of version 2 may have changed")
    // Not the exception that Delta answers by trying the next version, which would be refused
    // too, nor a refusal of the table or of the writer.
    refused should not be a[FileAlreadyExistsException]
    refused should not be a[WriteRefusedException]
    refused should not be an[EpochNotInForceException]
    // An answer of the store, asked once, and no version lost to another writer.
    lake.store.calls.count(_ == Take) - takesBefore shouldBe 1
    run.contention shouldBe 0L
    Files.exists(lake.commitFile(3)) shouldBe false
    lake.entry(3) shouldBe None
    lake.temps shouldBe tempsBefore

    // Shaped again against the table as it is now, the commit is written.
    run.basedOn(lake.location, 2L)(lake.commit(3)(append(3)))
    lake.committed(3) shouldBe append(3)
    lake.entry(3).value.basedOn shouldBe Some(2L)
  }

  test("a commit with a base is held to a commit of a writer that names none, and of no run") {
    val lake = new Lake().withCommits(last = 0)
    // An operator's ALTER: no context, no base, and a change of the table all the same.
    lake.commit(1)(Seq("""{"commitInfo":{"operation":"SET TBLPROPERTIES"}}""") ++ Creation.tail)

    val run = CommitContext.forRun(UUID.randomUUID())
    an[TableChangedSinceBaseException] should be thrownBy
      run.basedOn(lake.location, 0L)(lake.commit(2)(append(2)))
    // A writer that names no base is held to none.
    run.attribute(lake.commit(2)(append(2)))
    lake.committed(2) shouldBe append(2)
  }

  test("a base is of its table: a commit of another table in its block names none") {
    val orders = new Lake().withCommits(last = 0)
    val returns = new Lake().withCommits(last = 0)
    // The other table changed after its version 0, which a commit based on 0 is refused for.
    returns.commit(1)(append(1) :+ ChangeOfMetadata)
    val run = CommitContext.forRun(UUID.randomUUID())

    run.basedOn(orders.location, 0L) {
      returns.commit(2)(append(2))
      orders.commit(1)(append(1))
    }

    returns.committed(2) shouldBe append(2)
    returns.entry(2).value.basedOn shouldBe None
    // The run's all the same.
    returns.entry(2).value.runId shouldBe Some(run.runId)
    orders.entry(1).value.basedOn shouldBe Some(0L)
  }

  test("a base is spent by the first commit of its table in its block: a later one names none") {
    val lake = new Lake().withCommits(last = 1)
    val run = CommitContext.forRun(UUID.randomUUID())

    run.basedOn(lake.location, 1L) {
      // The commit of the write, which changes the table; and one that Delta makes after it in
      // the same operation, as a compaction, of the table as that commit left it.
      lake.commit(2)(append(2) :+ ChangeOfMetadata)
      lake.commit(3)(append(3))
    }

    lake.entry(2).value.basedOn shouldBe Some(1L)
    lake.committed(3) shouldBe append(3)
    lake.entry(3).value.basedOn shouldBe None
    lake.entry(3).value.runId shouldBe Some(run.runId)
  }

  test("a version lost to another writer does not spend the base: the next version names it") {
    val lake = new Lake().withCommits(last = 1)
    val run = CommitContext.forRun(UUID.randomUUID())

    run.basedOn(lake.location, 0L) {
      a[FileAlreadyExistsException] should be thrownBy lake.commit(1)(append(99))
      lake.commit(2)(append(2))
    }

    lake.entry(2).value.basedOn shouldBe Some(0L)
  }

  test("a base is of its table however its path is written: through a link, or without a scheme") {
    val lake = new Lake().withCommits(last = 0)
    lake.commit(1)(append(1) :+ ChangeOfMetadata)
    val link = Files.createSymbolicLink(lake.directory.resolveSibling("by-a-link"), lake.directory)
    val run = CommitContext.forRun(UUID.randomUUID())

    Seq(link.toString, lake.directory.toString).foreach { location =>
      withClue(location) {
        an[TableChangedSinceBaseException] should be thrownBy
          run.basedOn(location, 0L)(lake.commit(2)(append(2)))
      }
    }
    run.basedOn(link.toString, 1L)(lake.commit(2)(append(2)))
    lake.entry(2).value.basedOn shouldBe Some(1L)
  }

  // ---------------------------------------------------------------------------------------------
  // The count that a writer expects (ADR-0032)
  // ---------------------------------------------------------------------------------------------

  test("a commit that says the count that its writer expects is written as any other") {
    val lake = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())

    run.expecting(lake.location, Expected.exactly(Written, 3L))(lake.commit(1)(counted(1, 3)))

    lake.committed(1) shouldBe counted(1, 3)
    lake.entry(1).value.runId shouldBe Some(run.runId)
  }

  test("a commit that says another count is refused before anything is asked, and leaves nothing") {
    val lake = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())
    val (tempsBefore, callsBefore) = (lake.temps, lake.store.calls.size)

    val refused = the[CountNotExpectedException] thrownBy
      run.expecting(lake.location, Expected.exactly(Written, 3L))(lake.commit(1)(counted(1, 2)))

    refused.table shouldBe lake.table
    (refused.version, refused.expected, refused.said) shouldBe ((1L, s"$Written 3", Right(2L)))
    refused.getMessage should include(s"expected the count $Written 3, and it says 2")
    // Not the exception that Delta answers by trying the next version.
    refused should not be a[FileAlreadyExistsException]
    lake.store.calls.size shouldBe callsBefore
    lake.temps shouldBe tempsBefore
    Files.exists(lake.commitFile(1)) shouldBe false
    lake.entry(1) shouldBe None
  }

  test("a count asked for as the commit is made is what it is then") {
    val lake = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())
    val counter = new java.util.concurrent.atomic.AtomicLong

    run.expecting(lake.location, Expected.askedAtCommit(Written, () => counter.get)) {
      // Counted as the write reads its rows, after the block was entered.
      counter.set(4L)
      lake.commit(1)(counted(1, 4))
    }
    lake.committed(1) shouldBe counted(1, 4)
  }

  test("a commit that says no count, or whose first line is no commitInfo, is refused") {
    val lake = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())
    val noCount = append(1).prepended("""{"commitInfo":{"operation":"WRITE"}}""")

    Seq(
      noCount -> s"its commitInfo says no count $Written",
      append(1) -> "the first line of the commit is not its commitInfo"
    ).foreach { case (actions, why) =>
      withClue(why) {
        val refused = the[CountNotExpectedException] thrownBy
          run.expecting(lake.location, Expected.exactly(Written, 1L))(lake.commit(1)(actions))
        refused.said shouldBe Left(why)
      }
    }
    // A writer that expects nothing is held to nothing.
    run.attribute(lake.commit(1)(noCount))
    lake.committed(1) shouldBe noCount
  }

  test("a count of the rows in the files that a commit adds, unsaid, is 0 where it adds none") {
    val lake = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())
    // An overwrite of the rows of a source that writes none: its transaction, and the file of
    // the source that it takes away; and one with the file of its change data too, which is no
    // file of data.
    val removing = unsaid(s"""{"remove":{"path":"part-0.parquet","dataChange":true}}""")
    val withChangeData = unsaid(s"""{"cdc":{"path":"_change_data/c.parquet","dataChange":false}}""")

    run.expecting(lake.location, NoneInFilesAdded)(lake.commit(1)(removing))
    run.expecting(lake.location, NoneInFilesAdded)(lake.commit(2)(withChangeData))

    lake.committed(1) shouldBe removing
    lake.committed(2) shouldBe withChangeData
    lake.entry(2).value.runId shouldBe Some(run.runId)
  }

  test("a count unsaid by a commit with a line that adds a file is refused, and leaves nothing") {
    val lake = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())
    val adding = unsaid(LakeFixture.append(1).head)
    val (tempsBefore, takesBefore) = (lake.temps, lake.store.calls.count(_ == Take))

    val refused = the[CountNotExpectedException] thrownBy
      run.expecting(lake.location, NoneInFilesAdded)(lake.commit(1)(adding))

    (refused.version, refused.expected) shouldBe ((1L, s"$Written 0"))
    refused.said shouldBe Left(
      s"its commitInfo says no count $Written, and a line of it adds a file"
    )
    refused should not be a[FileAlreadyExistsException]
    // Decided once its lines were written, before its version was taken: its temporary file is
    // gone, and nothing was claimed.
    lake.store.calls.count(_ == Take) shouldBe takesBefore
    lake.temps shouldBe tempsBefore
    Files.exists(lake.commitFile(1)) shouldBe false
    lake.entry(1) shouldBe None
    // The same commit, with its count, is written.
    run.expecting(lake.location, NoneInFilesAdded)(lake.commit(1)(counted(1, 0)))
    lake.committed(1) shouldBe counted(1, 0)
  }

  test("a count unsaid is refused by the first line where rows are expected, or no file is said") {
    val lake = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())
    val removing = unsaid(s"""{"remove":{"path":"part-0.parquet","dataChange":true}}""")

    Seq(
      // Rows that the run counted, and that no file of the commit has.
      Expected.exactly(Written, 1L).inTheFilesAdded -> s"$Written 1",
      // A count that the writer does not say is of the files added: the rows that a MERGE was
      // given are not.
      Expected.exactly(Written, 0L) -> s"$Written 0",
      Expected.exactly(Given, 0L) -> s"$Given 0"
    ).foreach { case (expected, said) =>
      withClue(said) {
        val callsBefore = lake.store.calls.size
        val refused = the[CountNotExpectedException] thrownBy
          run.expecting(lake.location, expected)(lake.commit(1)(removing))
        refused.expected shouldBe said
        refused.said shouldBe Left(s"its commitInfo says no count ${expected.metric}")
        lake.store.calls.size shouldBe callsBefore
      }
    }
    // A first line that is no commitInfo is no count, of the files added or not.
    the[CountNotExpectedException]
      .thrownBy(
        run.expecting(lake.location, NoneInFilesAdded)(
          lake.commit(1)(Seq("""{"txn":{"appId":"a","version":1}}"""))
        )
      )
      .said shouldBe Left("the first line of the commit is not its commitInfo")
    lake.entry(1) shouldBe None
  }

  test("a count less another is what the commit says of the first less what it says of the other") {
    val lake = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())
    def ofItsSource(rows: Long) = Expected.exactly(Written, rows).inTheFilesAdded.less(Copied)
    // Two rows of the source, and one of another that the overwrite wrote again.
    val withACopy = copying(1, written = 3, copied = 1)

    val refused = the[CountNotExpectedException] thrownBy
      run.expecting(lake.location, ofItsSource(3L))(lake.commit(1)(withACopy))
    (refused.expected, refused.said) shouldBe ((s"$Written less $Copied 3", Right(2L)))
    refused.getMessage should include(s"expected the count $Written less $Copied 3, and it says 2")

    run.expecting(lake.location, ofItsSource(2L))(lake.commit(1)(withACopy))
    lake.committed(1) shouldBe withACopy
    // No row of the source: the rows copied alone, in a file that the commit adds.
    run.expecting(lake.location, ofItsSource(0L))(
      lake.commit(2)(copying(2, written = 1, copied = 1))
    )
    lake.committed(2) shouldBe copying(2, written = 1, copied = 1)
    // Neither count, and no file: none.
    val removing = unsaid(s"""{"remove":{"path":"part-1.parquet","dataChange":true}}""")
    run.expecting(lake.location, ofItsSource(0L))(lake.commit(3)(removing))
    lake.committed(3) shouldBe removing
    // Neither, and a file: refused after its lines.
    the[CountNotExpectedException]
      .thrownBy(
        run.expecting(lake.location, ofItsSource(0L))(
          lake.commit(4)(unsaid(LakeFixture.append(4).head))
        )
      )
      .said shouldBe Left(s"its commitInfo says no count $Written, and a line of it adds a file")
  }

  test("a count less another that the commit says one of alone is refused by its first line") {
    val lake = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())
    val expected = Expected.exactly(Written, 2L).inTheFilesAdded.less(Copied)
    val callsBefore = lake.store.calls.size

    // An overwrite of every row says no copies; nor does an append.
    val refused = the[CountNotExpectedException] thrownBy
      run.expecting(lake.location, expected)(lake.commit(1)(counted(1, 2)))

    refused.said shouldBe Left(s"its commitInfo says no count $Copied")
    lake.store.calls.size shouldBe callsBefore
    lake.entry(1) shouldBe None
  }

  test(
    "a count is of its table, held by its first commit in the block, and not by a lost version"
  ) {
    val orders = new Lake().withCommits(last = 1)
    val returns = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())

    run.expecting(orders.location, Expected.exactly(Written, 2L)) {
      // A commit of another table is held to nothing.
      returns.commit(1)(counted(1, 7))
      // A version lost to another writer is not the commit that the count is of.
      a[FileAlreadyExistsException] should be thrownBy orders.commit(1)(counted(1, 2))
      orders.commit(2)(counted(2, 2))
      // A commit after it in the operation of the write, as a compaction, is held to nothing.
      orders.commit(3)(counted(3, 9))
    }

    returns.committed(1) shouldBe counted(1, 7)
    orders.committed(2) shouldBe counted(2, 2)
    orders.committed(3) shouldBe counted(3, 9)
  }

  test(
    "a count and a base hold the first commit of their table together, either inside the other"
  ) {
    val lake = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())

    an[CountNotExpectedException] should be thrownBy
      run.basedOn(lake.location, 0L) {
        run.expecting(lake.location, Expected.exactly(Written, 3L))(lake.commit(1)(counted(1, 1)))
      }
    run.expecting(lake.location, Expected.exactly(Written, 1L)) {
      run.basedOn(lake.location, 0L)(lake.commit(1)(counted(1, 1)))
    }
    lake.entry(1).value.basedOn shouldBe Some(0L)

    run.basedOn(lake.location, 1L) {
      run.expecting(lake.location, Expected.exactly(Written, 2L))(lake.commit(2)(counted(2, 2)))
    }
    lake.entry(2).value.basedOn shouldBe Some(1L)
  }

  // What a commit says of itself (ADR-0037 §1)

  /** The state of a sequence, as the commit of a batch is to say it. */
  private val State = """"state":{"format":1,"after":{"watermark":{"value":"2026-11-19"}}}"""

  /** A commit of an append whose commitInfo says `text` of the commit, as Delta writes it. */
  private def saying(version: Long, text: String): Seq[String] =
    LakeFixture
      .append(version)
      .prepended(
        s"""{"commitInfo":{"timestamp":1763200000000,"operation":"WRITE","userMetadata":"""" +
          text.replace("\\", "\\\\").replace("\"", "\\\"") + """"}}"""
      )

  test("a commit that does not say what it is held to say is refused, and leaves nothing") {
    val lake = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())
    val (tempsBefore, callsBefore) = (lake.temps, lake.store.calls.size)

    val refused = the[NotSaidException] thrownBy
      run.saying(lake.location, State)(lake.commit(1)(saying(1, """{"batch_seq":1}""")))

    refused.table shouldBe lake.table
    (refused.version, refused.expected) shouldBe ((1L, State))
    refused.getMessage should include(
      s"its writer holds it to say of itself $State, and what its commitInfo says of the " +
        "commit (userMetadata) does not have it"
    )
    // Not the exception that Delta answers by trying the next version.
    refused should not be a[FileAlreadyExistsException]
    lake.store.calls.size shouldBe callsBefore
    lake.temps shouldBe tempsBefore
    Files.exists(lake.commitFile(1)) shouldBe false
    lake.entry(1) shouldBe None

    // One that says nothing of itself, and one whose first line is no commitInfo.
    Seq(counted(1, 2), append(1)).foreach { actions =>
      a[NotSaidException] should be thrownBy run.saying(lake.location, State)(
        lake.commit(1)(actions)
      )
    }
    lake.entry(1) shouldBe None

    // Said, it is written as any other; and a writer that holds it to nothing is held to nothing.
    val said = saying(1, s"""{"batch_seq":1,$State}""")
    run.saying(lake.location, State)(lake.commit(1)(said))
    lake.committed(1) shouldBe said
    run.attribute(lake.commit(2)(saying(2, """{"batch_seq":2}""")))
    lake.entry(2).value.runId shouldBe Some(run.runId)
  }

  test("a commit that is a RESTORE is refused whoever makes it, and leaves nothing") {
    val lake = new Lake().withCommits(last = 1)
    val (tempsBefore, callsBefore) = (lake.temps, lake.store.calls.size)

    /** A commit of `operation`, with the files that an append adds. */
    def of(version: Long, operation: String): Seq[String] =
      LakeFixture
        .append(version)
        .prepended(
          s"""{"commitInfo":{"timestamp":1763200000000,"operation":"$operation",""" +
            """"operationParameters":{"version":0,"timestamp":null},"readVersion":1}}"""
        )

    val refused = the[RestoreRefusedException] thrownBy lake.commit(2)(of(2, "RESTORE"))

    (refused.table, refused.version) shouldBe ((lake.table, 2L))
    refused.getMessage should startWith(
      s"version 2 of ${lake.table} was not committed: it is a RESTORE, which takes the rows of " +
        "the table back to an earlier version and not the batches that the table says are written"
    )
    // The way to go, with the command for a table that is to start again.
    refused.getMessage should include(
      s"lakehouse-ingestion maintain-table reset --table ${lake.table} --reason <text>"
    )
    refused.getMessage should include("lakehouse-ingestion reset-state")
    // Not the exception that Delta answers by trying the next version.
    refused should not be a[FileAlreadyExistsException]
    lake.store.calls.size shouldBe callsBefore
    lake.temps shouldBe tempsBefore
    Files.exists(lake.commitFile(2)) shouldBe false
    lake.entry(2) shouldBe None

    // Under a run, and held to say something that it does say, it is a RESTORE still.
    val run = CommitContext.forRun(UUID.randomUUID())
    a[RestoreRefusedException] should be thrownBy run.attribute(lake.commit(2)(of(2, "RESTORE")))
    val said = saying(2, s"""{"batch_seq":1,$State}""")
    val restoreThatSays = said.head.replace("\"WRITE\"", "\"RESTORE\"") +: said.tail
    a[RestoreRefusedException] should be thrownBy
      run.saying(lake.location, State)(lake.commit(2)(restoreThatSays))
    lake.entry(2) shouldBe None

    // Any other operation is written, and so is a commit that says the name in what its writer
    // says of it.
    lake.commit(2)(of(2, "WRITE"))
    lake.committed(2) shouldBe of(2, "WRITE")
    val spelt = saying(3, """{"operation":"RESTORE"}""")
    lake.commit(3)(spelt)
    lake.committed(3) shouldBe spelt
  }

  test(
    "what a commit is to say is of its table, held by its first commit in the block, and not " +
      "by a lost version; beside a count and a base"
  ) {
    val orders = new Lake().withCommits(last = 1)
    val returns = new Lake().withCommits(last = 0)
    val run = CommitContext.forRun(UUID.randomUUID())
    val said = s"""{"batch_seq":2,$State}"""

    run.saying(orders.location, State) {
      // A commit of another table is held to nothing.
      returns.commit(1)(counted(1, 7))
      // A version lost to another writer is not the commit that is held.
      a[FileAlreadyExistsException] should be thrownBy orders.commit(1)(saying(1, said))
      orders.commit(2)(saying(2, said))
      // A commit after it in the operation of the write is held to nothing.
      orders.commit(3)(counted(3, 9))
    }
    returns.committed(1) shouldBe counted(1, 7)
    orders.committed(2) shouldBe saying(2, said)
    orders.committed(3) shouldBe counted(3, 9)

    // With a count and a base, in whatever order the blocks are entered: the one commit is held
    // to the three, and refused by the one that it does not meet.
    def both(text: String, rows: Long): Seq[String] = {
      val info = counted(4, rows)
      val first = info.head.stripSuffix("}}") + ""","userMetadata":"""" +
        text.replace("\\", "\\\\").replace("\"", "\\\"") + """"}}"""
      first +: info.tail
    }
    a[NotSaidException] should be thrownBy
      run.saying(orders.location, State) {
        run.expecting(orders.location, Expected.exactly(Written, 2L)) {
          run.basedOn(orders.location, 3L)(orders.commit(4)(both("""{"batch_seq":3}""", 2)))
        }
      }
    a[CountNotExpectedException] should be thrownBy
      run.expecting(orders.location, Expected.exactly(Written, 2L)) {
        run.basedOn(orders.location, 3L) {
          run.saying(orders.location, State)(orders.commit(4)(both(said, 5)))
        }
      }
    orders.entry(4) shouldBe None
    run.basedOn(orders.location, 3L) {
      run.saying(orders.location, State) {
        run.expecting(orders.location, Expected.exactly(Written, 2L)) {
          orders.commit(4)(both(said, 2))
        }
      }
    }
    orders.committed(4) shouldBe both(said, 2)
    orders.entry(4).value.basedOn shouldBe Some(3L)
  }

  test("F9: a table deleted and created again at its path is refused until its registry is reset") {
    val lake = new Lake().withCommits(last = 2)
    val entriesBefore = (0L to 2L).map(lake.entry)
    // The table is dropped by deleting its files. The registry knows nothing of it.
    (0L to 2L).foreach(version => Files.delete(lake.commitFile(version)))
    lake.temps.foreach(Files.delete)

    val refused = the[StaleRegistrationException] thrownBy lake.commit(0)(Creation)

    refused.getMessage should include("up to version 2")
    Files.exists(lake.commitFile(0)) shouldBe false
    lake.temps shouldBe empty
    // Entry 0 of the old table was not taken for the commit of the new one.
    (0L to 2L).map(lake.entry) shouldBe entriesBefore
  }

  test("a creation that another writer has in flight is a taken version, not an earlier table") {
    val lake = new Lake
    lake.memory.register(lake.table, Registration.NotYetCreated, None)
    lake.memory.take(lake.claimBy("creator", version = 0))

    a[FileAlreadyExistsException] should be thrownBy lake.commit(0)(Creation)
  }

  test("a creation that another writer finishes while this one starts is a taken version too") {
    // The other creator does all of it, and more, after this one has looked at the log and
    // before it looks at the registry: once before the registration is read, once after.
    Seq[Operation](ReadRegistration, Register).foreach { between =>
      val lake = new Lake
      lake.store.afterNext(between) {
        lake.commit(0)(Creation)
        lake.commit(1)(append(1))
      }

      val taken = the[FileAlreadyExistsException] thrownBy lake.commit(0)(append(99))

      // Not a table that was dropped and created again: nothing for an operator to reset.
      taken.getClass shouldBe classOf[FileAlreadyExistsException]
      lake.committed(0) shouldBe Creation
      (0L to 1L).map(lake.entry(_).value.complete) shouldBe Seq(true, true)
      // The winner's two files, and nothing of the writer that lost.
      lake.temps should have size 2
    }
  }

  test("a table registered by a creator that died before its first commit can be created") {
    val lake = new Lake
    a[SimulatedCrash] should be thrownBy
      lake.commit(0, lake.logStore(LogStores.crashAt(FaultPoint.BeforeInsert)))(Creation)
    lake.memory.registration(lake.table).value.registeredVersion shouldBe Registration.NotYetCreated
    lake.entry(0) shouldBe None

    lake.commit(0)(Creation)

    lake.entry(0).value.complete shouldBe true
  }

  test("an adopted table is written from the version after the one it was adopted at") {
    val lake = new Lake
    lake.memory.register(lake.table, 41L, Some(TableId))
    Files.write(lake.commitFile(41), append(41).asJava)

    // Commit 41 was made before the table was coordinated: it has no entry, and needs none.
    lake.commit(42)(append(42))
    lake.entry(42).value.complete shouldBe true

    // At or below it, nothing is written: not version 0, not a hole in the old log.
    Seq(0L, 40L).foreach { version =>
      val refused = the[StaleRegistrationException] thrownBy lake.commit(version)(append(version))
      refused.getMessage should include("adopted at version 41")
      Files.exists(lake.commitFile(version)) shouldBe false
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The commit before: published before anything is written after it
  // ---------------------------------------------------------------------------------------------

  test("a commit that was taken and not published is published before the next version") {
    val lake = new Lake().withCommits(last = 0)
    val unfinished = lake.crashedAt(FaultPoint.AfterInsert, version = 1)
    unfinished.complete shouldBe false
    Files.exists(lake.commitFile(1)) shouldBe false

    lake.commit(2)(append(2))

    lake.committed(1) shouldBe append(1)
    lake.entry(1).value.complete shouldBe true
    lake.committed(2) shouldBe append(2)
  }

  test("a commit that was published and not acknowledged is acknowledged by the next writer") {
    val lake = new Lake().withCommits(last = 0)
    lake.crashedAt(FaultPoint.AfterPublish, version = 1).complete shouldBe false
    lake.committed(1) shouldBe append(1)

    lake.commit(2)(append(2))

    lake.entry(1).value.complete shouldBe true
    lake.committed(1) shouldBe append(1)
  }

  test("a commit that is neither in the log nor in the registry stops the next writer") {
    val lake = new Lake().withCommits(last = 0)

    val failure = the[IOException] thrownBy lake.commit(2)(append(2))

    failure.getMessage should include("version 1 is not in its log")
    lake.entry(2) shouldBe None
  }

  test("F14: a commit recorded as published and gone from the log stops the next writer") {
    val lake = new Lake().withCommits(last = 1)
    // A writer that holds the table in memory does not list the log before it commits.
    Files.delete(lake.commitFile(1))
    val tempsBefore = lake.temps

    val missing = the[CommitMissingException] thrownBy lake.commit(2)(append(2))

    (missing.table, missing.version) shouldBe ((lake.table, 1L))
    // Nothing is written after the hole: readers are still stopped at it, by name.
    lake.entry(2) shouldBe None
    Files.exists(lake.commitFile(2)) shouldBe false
    lake.temps shouldBe tempsBefore
    a[CommitMissingException] should be thrownBy lake.list()
  }

  test("a table dropped under a writer that holds it in memory is not written again") {
    val lake = new Lake().withCommits(last = 2)
    // The table is dropped by deleting its files; the writer goes on to its next version.
    (0L to 2L).foreach(version => Files.delete(lake.commitFile(version)))
    lake.temps.foreach(Files.delete)

    a[CommitMissingException] should be thrownBy lake.commit(3)(append(3))

    // Not a log with one commit in it, for the next reader to make something of.
    Files.exists(lake.commitFile(3)) shouldBe false
    lake.temps shouldBe empty
    lake.entry(3) shouldBe None
  }

  test("a taken commit whose temporary file is gone stops the next writer, by name") {
    val lake = new Lake().withCommits(last = 0)
    val unfinished = lake.crashedAt(FaultPoint.AfterInsert, version = 1)
    Files.delete(lake.tempOf(unfinished))

    val lost = the[UnpublishableCommitException] thrownBy lake.commit(2)(append(2))

    (lost.version, lost.tempPath) shouldBe ((1L, unfinished.tempPath))
    // Nothing is published in its place, and nothing after it.
    Seq(1L, 2L).foreach(version => Files.exists(lake.commitFile(version)) shouldBe false)
    lake.entry(1) shouldBe Some(unfinished)
    lake.entry(2) shouldBe None
  }

  // ---------------------------------------------------------------------------------------------
  // Writers that die, a store that fails, a storage that fails
  // ---------------------------------------------------------------------------------------------

  test("F1: a writer that dies before taking its version leaves only an orphan temporary file") {
    val lake = new Lake().withCommits(last = 0)
    val tempsBefore = lake.temps

    a[SimulatedCrash] should be thrownBy
      lake.commit(1, lake.logStore(LogStores.crashAt(FaultPoint.BeforeInsert)))(append(1))

    lake.entry(1) shouldBe None
    Files.exists(lake.commitFile(1)) shouldBe false
    val orphan = lake.temps.diff(tempsBefore)
    orphan should have size 1

    // The version is free: the next writer commits it.
    lake.commit(1)(Seq("the next writer's commit"))
    lake.committed(1) shouldBe Seq("the next writer's commit")
    lake.entry(1).value.complete shouldBe true
    // The orphan waits for the garbage collection, which is a maintenance operation.
    lake.temps should contain(orphan.head)
  }

  test("F5: while the store cannot be reached, a commit fails and writes nothing") {
    val lake = new Lake().withCommits(last = 0)
    val tempsBefore = lake.temps
    val writer = lake.logStore()

    lake.store.down()
    val failure = the[IOException] thrownBy lake.commit(1, writer)(append(1))

    failure should not be a[FileAlreadyExistsException]
    Files.exists(lake.commitFile(1)) shouldBe false
    lake.temps shouldBe tempsBefore
    lake.entry(1) shouldBe None

    // Failing closed is not failing for ever: the same writer commits when the store is back.
    lake.store.up()
    lake.commit(1, writer)(append(1))
    lake.entry(1).value.complete shouldBe true
  }

  test("F5: a store that fails at the moment of the INSERT fails the commit after a few attempts") {
    val lake = new Lake().withCommits(last = 0)
    val tempsBefore = lake.temps
    val takesBefore = lake.store.calls.count(_ == Take)
    val storeFailsNow = LogStores.at(FaultPoint.BeforeInsert)(lake.store.down())

    val failure = the[IOException] thrownBy lake.commit(1, lake.logStore(storeFailsNow))(append(1))

    failure should not be a[FileAlreadyExistsException]
    lake.store.calls.count(_ == Take) - takesBefore shouldBe LogStores.Impatient.attempts
    Files.exists(lake.commitFile(1)) shouldBe false
    lake.entry(1) shouldBe None
    // The writer cannot know that the INSERT did not land, so the file it would point at stays.
    lake.temps.diff(tempsBefore) should have size 1
  }

  test("F15: a version taken while the reply was lost is the writer's own, and it commits") {
    val lake = new Lake().withCommits(last = 0)
    lake.store.failNext(Take, ReplyLost)

    lake.commit(1)(append(1))

    lake.committed(1) shouldBe append(1)
    lake.entry(1).value.complete shouldBe true
    // The entry is the one the lost call made: the repeated claim found it, and made no other.
    Files.isSameFile(lake.tempOf(lake.entry(1).value), lake.commitFile(1)) shouldBe true
  }

  test("F15: a claim that never arrived, repeated after another writer's, is told so") {
    val lake = new Lake().withCommits(last = 0)
    val another = lake.claimBy("another-writer", version = 1)
    lake.store.failNext(Take, Preempted(by = another))
    val tempsBefore = lake.temps

    val taken = the[FileAlreadyExistsException] thrownBy lake.commit(1)(append(1))

    taken.getClass shouldBe classOf[FileAlreadyExistsException]
    lake.entry(1).value.tempPath shouldBe another.tempPath
    Files.exists(lake.commitFile(1)) shouldBe false
    lake.temps shouldBe tempsBefore
  }

  test("F15: if the store stays down after the INSERT landed, the commit fails and still exists") {
    val lake = new Lake().withCommits(last = 0)
    lake.store.failNext(Take, ReplyLost, Unreachable, Unreachable)

    val failure = the[IOException] thrownBy lake.commit(1)(append(1))

    // The writer does not know it, but version 1 is its own: the entry and its file are there.
    failure should not be a[FileAlreadyExistsException]
    val landed = lake.entry(1).value
    landed.complete shouldBe false
    Files.readAllLines(lake.tempOf(landed)).asScala shouldBe append(1)
    Files.exists(lake.commitFile(1)) shouldBe false

    // Whoever comes next publishes it.
    lake.commit(2)(append(2))
    lake.committed(1) shouldBe append(1)
    lake.entry(1).value.complete shouldBe true
  }

  test("F6: a store that fails after the INSERT does not fail the commit") {
    val lake = new Lake().withCommits(last = 0)
    lake.store.failNext(Complete, Unreachable)

    // No exception: the commit is visible, which is all Delta needs.
    lake.commit(1)(append(1))

    lake.committed(1) shouldBe append(1)
    lake.entry(1).value.complete shouldBe false

    // The acknowledgement is made by the next writer.
    lake.commit(2)(append(2))
    lake.entry(1).value.complete shouldBe true
  }

  test("F16: a publish that fails is tried again") {
    val lake = new Lake().withCommits(last = 0)
    val storage = new FailingPublishes(failures = 1)

    lake.commit(1, lake.logStore(storageOf = _ => storage))(append(1))

    storage.publishes shouldBe 2
    lake.committed(1) shouldBe append(1)
    lake.entry(1).value.complete shouldBe true
  }

  test("F16: a publish that keeps failing is reported as a commit that is pending, not done") {
    val lake = new Lake().withCommits(last = 0)
    // The log directory accepts no new name; its directory of temporary files still does.
    Files.setPosixFilePermissions(lake.log, PosixFilePermissions.fromString("r-xr-xr-x"))
    val pending =
      try {
        assume(!Files.isWritable(lake.log), "this user may write to any directory")
        the[CommitPublicationPendingException] thrownBy lake.commit(1)(append(1))
      } finally
        Files.setPosixFilePermissions(lake.log, PosixFilePermissions.fromString("rwxr-xr-x")): Unit

    (pending.table, pending.version) shouldBe ((lake.table, 1L))
    pending.getCause shouldBe an[IOException]
    Files.exists(lake.commitFile(1)) shouldBe false
    // The commit happened: the version is taken, and its bytes are kept.
    val taken = lake.entry(1).value
    taken.complete shouldBe false
    Files.readAllLines(lake.tempOf(taken)).asScala shouldBe append(1)

    // With the storage back, the next writer publishes it before its own.
    lake.commit(2)(append(2))
    lake.committed(1) shouldBe append(1)
    lake.entry(1).value.complete shouldBe true
  }

  // ---------------------------------------------------------------------------------------------
  // Files that are not commits, and what the LogStore refuses to touch
  // ---------------------------------------------------------------------------------------------

  test("only <digits>.json directly under _delta_log is a commit") {
    def version(path: String): Option[Long] = PostgresLogStore.commitVersion(new Path(path))

    version("file:/lake/orders/_delta_log/00000000000000000007.json") shouldBe Some(7L)
    // Delta reads any run of digits as a version, so this is the same commit.
    version("file:/lake/orders/_delta_log/7.json") shouldBe Some(7L)

    Seq(
      "file:/lake/orders/_delta_log/_last_checkpoint",
      "file:/lake/orders/_delta_log/00000000000000000007.crc",
      "file:/lake/orders/_delta_log/00000000000000000007.checkpoint.parquet",
      "file:/lake/orders/_delta_log/00000000000000000007.checkpoint.0a1b2c3d.json",
      "file:/lake/orders/_delta_log/_staged_commits/00000000000000000007.json",
      "file:/lake/orders/part-00000000000000000007.json",
      "file:/lake/orders/00000000000000000007.json",
      "file:/lake/orders/_delta_log/99999999999999999999999.json"
    ).foreach(path => withClue(s"$path: ")(version(path) shouldBe None))
  }

  test("a file that is not a commit is written whole and replaced whole, without the registry") {
    val lake = new Lake
    val pointer = lake.log.resolve("_last_checkpoint")
    val writer = lake.logStore()

    Seq("""{"version":10}""", """{"version":20}""").foreach { content =>
      writer.write(hadoop(pointer), Iterator(content).asJava, true, conf)
      Files.readAllLines(pointer).asScala shouldBe Seq(content)
    }

    lake.store.calls shouldBe empty
    lake.temps shouldBe empty
  }

  test("a file that is not a commit and must not be overwritten is written only if absent") {
    val lake = new Lake
    val checkpoint =
      lake.log.resolve("00000000000000000010.checkpoint.3a0d1b5e-2f5b-4d42-9d0e-5f6c1a2b3c4d.json")
    val writer = lake.logStore()

    writer.write(hadoop(checkpoint), Iterator("the checkpoint").asJava, false, conf)
    val again = the[FileAlreadyExistsException] thrownBy
      writer.write(hadoop(checkpoint), Iterator("another").asJava, false, conf)

    again.getClass shouldBe classOf[FileAlreadyExistsException]
    Files.readAllLines(checkpoint).asScala shouldBe Seq("the checkpoint")
    lake.store.calls shouldBe empty
    // Its content has its final name: the temporary one is gone, both times.
    lake.temps shouldBe empty
  }

  test("a commit is never overwritten") {
    val lake = new Lake().withCommits(last = 0)

    val refused = the[IOException] thrownBy
      lake.logStore().write(hadoop(lake.commitFile(0)), Iterator("rewritten").asJava, true, conf)

    refused.getMessage should include("never rewritten")
    lake.committed(0) shouldBe Creation
  }

  test("a location the LogStore has no storage for is refused before anything is asked") {
    val lake = new Lake
    // file: served by something that is not Hadoop's local file system.
    val replaced = new Configuration(conf)
    replaced.set("fs.file.impl", classOf[LogStorageSpec.RenamingElsewhere].getName)
    replaced.setBoolean("fs.file.impl.disable.cache", true)
    val writer = lake.logStore()

    Seq(lake.commitFile(0), lake.log.resolve("_last_checkpoint")).foreach { file =>
      an[UnsupportedTableLocationException] should be thrownBy
        writer.write(hadoop(file), Creation.iterator.asJava, false, replaced)
      an[UnsupportedTableLocationException] should be thrownBy
        writer.isPartialWriteVisible(hadoop(file), replaced)
    }

    lake.store.calls shouldBe empty
    Using.resource(Files.list(lake.log))(_.iterator.asScala.toList) shouldBe empty
  }

  test("on a local disk a file written in place can be read half written, and Delta is told") {
    val lake = new Lake
    lake.logStore().isPartialWriteVisible(hadoop(lake.commitFile(0)), conf) shouldBe true
  }

  test("the LogStore Delta creates needs its settings for a commit, and not before") {
    val lake = new Lake
    // The constructor Delta calls, with a configuration that has none of the settings.
    val unconfigured = new PostgresLogStore(new Configuration())

    // A file that needs no coordination needs no database.
    val pointer = lake.log.resolve("_last_checkpoint")
    unconfigured.write(hadoop(pointer), Iterator("""{"version":10}""").asJava, true, conf)
    Files.readAllLines(pointer).asScala shouldBe Seq("""{"version":10}""")

    val failure = the[IOException] thrownBy
      unconfigured.write(hadoop(lake.commitFile(0)), Creation.iterator.asJava, false, conf)
    failure.getMessage should include(CoordinationSettings.JdbcUrl)
    failure.getMessage should include(CoordinationSettings.PasswordRef)
    Files.exists(lake.commitFile(0)) shouldBe false
  }

  test("a delay configured at a fault point makes every commit wait there") {
    val lake = new Lake
    val delayed = new Configuration(conf)
    delayed.setLong(FaultHooks.delayKey(FaultPoint.AfterInsert), 150L)
    val writer = LogStores.over(lake.store, conf = delayed)

    val start = System.nanoTime()
    lake.commit(0, writer)(Creation)

    (System.nanoTime() - start) / 1000000 should be >= 140L
    lake.entry(0).value.complete shouldBe true
  }

  test("a delay configured for the commits of one table makes those wait, and no other") {
    val named = new Lake
    val another = new Lake
    val delayed = new Configuration(conf)
    delayed.setLong(FaultHooks.delayKey(FaultPoint.AfterInsert), 300L)
    delayed.set(FaultHooks.TableKey, named.location)
    val waitsBefore = FaultHooks.waitsAt(FaultPoint.AfterInsert)

    // The commits of the other table come first, as those of the staging of a batch do.
    val writerOfAnother = LogStores.over(another.store, conf = delayed)
    another.commit(0, writerOfAnother)(Creation)
    another.commit(1, writerOfAnother)(append(1))
    FaultHooks.waitsAt(FaultPoint.AfterInsert) shouldBe waitsBefore

    val start = System.nanoTime()
    named.commit(0, LogStores.over(named.store, conf = delayed))(Creation)

    (System.nanoTime() - start) / 1000000 should be >= 290L
    FaultHooks.waitsAt(FaultPoint.AfterInsert) shouldBe waitsBefore + 1
    Seq(named.entry(0), another.entry(0), another.entry(1)).foreach(_.value.complete shouldBe true)
  }

}

object PostgresLogStoreWriteSpec {

  /** The counts of a commit that a writer expects, by their names in its commitInfo. */
  private val Written = "numOutputRows"
  private val Given = "numSourceRows"

  /** A commit of an append whose commitInfo says how many rows it wrote, as Delta says it. */
  private val Copied = "numCopiedRows"

  /**
   * A commit of an overwrite of the rows of a source that wrote again rows of another source,
   * from a file with one of its own: its rows, with those copied, and those copied apart.
   */
  private def copying(version: Long, written: Long, copied: Long): Seq[String] =
    LakeFixture
      .append(version)
      .prepended(
        s"""{"commitInfo":{"timestamp":1763200000000,"operation":"WRITE",""" +
          s""""operationMetrics":{"numFiles":"1","numCopiedRows":"$copied",""" +
          s""""numOutputRows":"$written","numOutputBytes":"512"}}}"""
      )

  /** What the rows of a source in the files that a write adds are expected to be: none. */
  private val NoneInFilesAdded = Expected.exactly(Written, 0L).inTheFilesAdded

  /**
   * A commit whose commitInfo says no count of the rows that it wrote, as that of an overwrite of
   * the rows of a source that writes none (`DeltaCommitMetricsContractSpec`), with its
   * transaction and a line more.
   */
  private def unsaid(line: String): Seq[String] =
    Seq(
      """{"commitInfo":{"timestamp":1763200000000,"operation":"WRITE",""" +
        """"operationMetrics":{"numFiles":"0","numOutputBytes":"0"}}}""",
      """{"txn":{"appId":"shop.orders/silver","version":1}}""",
      line
    )

  private def counted(version: Long, rows: Long, metric: String = Written): Seq[String] =
    LakeFixture
      .append(version)
      .prepended(
        s"""{"commitInfo":{"timestamp":1763200000000,"operation":"WRITE",""" +
          s""""operationMetrics":{"numFiles":"1","$metric":"$rows","numOutputBytes":"512"}}}"""
      )

  /** An action that changes the metadata of a table, as a column added does. */
  private val ChangeOfMetadata = """{"metaData":{"id":"5a0d1a66","configuration":{}}}"""

  /** A storage whose first publishes fail, as one with a passing fault does. */
  final private class FailingPublishes(failures: Int) extends LogStorage {
    private val disk = LocalLogStorage.shared
    var publishes = 0

    override def partialWritesVisible: Boolean = disk.partialWritesVisible
    override def writeTemp(temp: Path, lines: Iterator[String]): Unit = disk.writeTemp(temp, lines)
    override def replace(temp: Path, target: Path): Unit = disk.replace(temp, target)
    override def discard(temp: Path): Unit = disk.discard(temp)

    override def publish(temp: Path, target: Path): PublishResult = {
      publishes += 1
      if (publishes <= failures) throw new IOException("injected fault: the storage failed")
      disk.publish(temp, target)
    }
  }
}
