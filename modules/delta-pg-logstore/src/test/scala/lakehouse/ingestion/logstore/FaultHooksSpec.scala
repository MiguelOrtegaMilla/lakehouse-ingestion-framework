package lakehouse.ingestion.logstore

import java.io.IOException
import java.nio.file.Files

import lakehouse.ingestion.logstore.coordination.TableUri
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

final class FaultHooksSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with ScratchDirectories {

  private val fs = FileSystem.getLocal(new Configuration())

  private def millisOf(body: => Unit): Long = {
    val start = System.nanoTime()
    body
    (System.nanoTime() - start) / 1000000
  }

  /** A table of the test's own, and where it is. */
  private def newTable(): (TableUri, String) = {
    val directory = Files.createDirectories(newDirectory().resolve("lake/orders"))
    val path = new Path("file", null, directory.toString)
    TableIdentity.of(path, fs) -> path.toString
  }

  /** How many waits at each point a configuration has caused in this JVM since `before`. */
  private def countedSince(before: Seq[Long]): Seq[Long] =
    FaultPoint.All.map(FaultHooks.waitsAt).zip(before).map { case (now, then) => now - then }

  test("a configuration without fault settings selects no hooks at all") {
    FaultHooks.from(new Configuration()) should be theSameInstanceAs FaultHooks.Off
  }

  test("each fault point has its own setting, and a configuration can only make a writer wait") {
    FaultPoint.All.map(FaultHooks.delayKey) shouldBe Seq(
      "lakehouse.logstore.fault.beforeInsert.delayMs",
      "lakehouse.logstore.fault.afterInsert.delayMs",
      "lakehouse.logstore.fault.afterPublish.delayMs"
    )

    val (table, _) = newTable()
    val conf = new Configuration()
    conf.setLong(FaultHooks.delayKey(FaultPoint.BeforeInsert), 120L)
    val hooks = FaultHooks.from(conf)

    // Measured with some slack: the sleep and this clock need not agree to the millisecond.
    millisOf(hooks.at(FaultPoint.BeforeInsert, table)) should be >= 110L
    // The other points are not delayed.
    millisOf {
      hooks.at(FaultPoint.AfterInsert, table)
      hooks.at(FaultPoint.AfterPublish, table)
    } should be < 100L
  }

  test("every wait that a configuration caused is counted, at its own point") {
    val (table, _) = newTable()
    val conf = new Configuration()
    conf.setLong(FaultHooks.delayKey(FaultPoint.AfterInsert), 1L)
    val hooks = FaultHooks.from(conf)
    // The count is the JVM's: other tests wait too.
    val before = FaultPoint.All.map(FaultHooks.waitsAt)

    (1 to 3).foreach(_ => FaultPoint.All.foreach(hooks.at(_, table)))
    // Hooks that a configuration did not select wait for nothing, and count nothing.
    FaultPoint.All.foreach(FaultHooks.Off.at(_, table))

    countedSince(before) shouldBe Seq(0L, 3L, 0L)
  }

  test("a configuration that names no table makes the commits of every table wait") {
    val (one, _) = newTable()
    val (another, _) = newTable()
    val conf = new Configuration()
    conf.setLong(FaultHooks.delayKey(FaultPoint.AfterInsert), 1L)
    val hooks = FaultHooks.from(conf)
    FaultHooks.tableIn(conf) shouldBe None
    val before = FaultPoint.All.map(FaultHooks.waitsAt)

    Seq(one, another, one).foreach(hooks.at(FaultPoint.AfterInsert, _))

    countedSince(before) shouldBe Seq(0L, 3L, 0L)
  }

  test("a configuration that names a table makes the commits of that table wait, and no other") {
    val (named, where) = newTable()
    val (another, _) = newTable()
    val conf = new Configuration()
    conf.setLong(FaultHooks.delayKey(FaultPoint.BeforeInsert), 120L)
    conf.set(FaultHooks.TableKey, where)
    val hooks = FaultHooks.from(conf)
    val before = FaultPoint.All.map(FaultHooks.waitsAt)

    // The commits of another table come first, and wait for nothing.
    millisOf((1 to 3).foreach(_ => hooks.at(FaultPoint.BeforeInsert, another))) should be < 100L
    countedSince(before) shouldBe Seq(0L, 0L, 0L)

    millisOf(hooks.at(FaultPoint.BeforeInsert, named)) should be >= 110L
    countedSince(before) shouldBe Seq(1L, 0L, 0L)
    // At the points that the configuration does not delay, its commits do not wait either.
    millisOf(hooks.at(FaultPoint.AfterInsert, named)) should be < 100L
  }

  test(
    "a configuration that says how many commits pass has that many pass each point with no " +
      "wait, among those that wait, and the one after them waits"
  ) {
    val (named, where) = newTable()
    val (another, _) = newTable()
    val conf = new Configuration()
    conf.setLong(FaultHooks.delayKey(FaultPoint.BeforeInsert), 120L)
    conf.setLong(FaultHooks.delayKey(FaultPoint.AfterPublish), 120L)
    conf.set(FaultHooks.TableKey, where)
    conf.setInt(FaultHooks.AfterKey, 1)
    FaultHooks.afterIn(conf) shouldBe 1
    FaultHooks.afterIn(new Configuration()) shouldBe 0
    val hooks = FaultHooks.from(conf)
    val before = FaultPoint.All.map(FaultHooks.waitsAt)

    // The commits of another table are not counted: they are not of those that wait.
    (1 to 3).foreach(_ => hooks.at(FaultPoint.BeforeInsert, another))
    // The first commit of the table passes each of its points, and the second waits at each.
    millisOf(FaultPoint.All.foreach(hooks.at(_, named))) should be < 100L
    countedSince(before) shouldBe Seq(0L, 0L, 0L)
    millisOf(hooks.at(FaultPoint.BeforeInsert, named)) should be >= 110L
    millisOf(hooks.at(FaultPoint.AfterInsert, named)) should be < 100L
    millisOf(hooks.at(FaultPoint.AfterPublish, named)) should be >= 110L
    countedSince(before) shouldBe Seq(1L, 0L, 1L)
    // And so does every commit after it.
    millisOf(hooks.at(FaultPoint.BeforeInsert, named)) should be >= 110L

    Seq("-1", "one", "1.5").foreach { text =>
      val wrong = new Configuration()
      wrong.set(FaultHooks.AfterKey, text)
      withClue(text) {
        intercept[IOException](FaultHooks.afterIn(wrong)).getMessage should include(
          s"${FaultHooks.AfterKey} must be a number of commits, 0 or more"
        )
      }
    }
  }

  test("the table of a configuration is the one that its path reaches, however it is spelled") {
    val (named, where) = newTable()
    val local = where.stripPrefix("file:")

    Seq(where, s"file://$local", local, s"$local/", s"  $local/../orders  ").foreach { spelled =>
      val conf = new Configuration()
      conf.set(FaultHooks.TableKey, spelled)

      withClue(s"spelled '$spelled': ")(FaultHooks.tableIn(conf).value shouldBe named)
      FaultHooks.tableNamedIn(conf).value shouldBe spelled.trim
    }

    // A table that is not there yet has its key already: a run makes its quarantine as it goes.
    val later = new Configuration()
    later.set(FaultHooks.TableKey, s"$local/../returns")
    FaultHooks.tableIn(later).value.value should endWith("/lake/returns")

    val none = new Configuration()
    none.set(FaultHooks.TableKey, "  ")
    FaultHooks.tableIn(none) shouldBe None
    FaultHooks.tableNamedIn(none) shouldBe None
  }

  test("a table that no LogStore can coordinate is an error that names the setting") {
    Seq("nowhere://bucket/lake/orders", "file://another-host/lake/orders").foreach { text =>
      val conf = new Configuration()
      conf.set(FaultHooks.TableKey, text)

      val asked = the[IOException] thrownBy FaultHooks.tableIn(conf)
      asked.getMessage should include("lakehouse.logstore.fault.table")

      // Hooks that wait at no point are none, whatever table they name; those that wait are
      // refused, and the commit that asks for them with them.
      FaultHooks.from(conf) should be theSameInstanceAs FaultHooks.Off
      conf.setLong(FaultHooks.delayKey(FaultPoint.AfterInsert), 1L)
      val failure = the[IOException] thrownBy FaultHooks.from(conf)
      failure.getMessage should include("lakehouse.logstore.fault.table")
    }
  }

  test("the waits a configuration asks for can be listed, in the order of the protocol") {
    FaultHooks.delaysIn(new Configuration()) shouldBe empty

    val conf = new Configuration()
    conf.setLong(FaultHooks.delayKey(FaultPoint.AfterPublish), 0L)
    conf.setLong(FaultHooks.delayKey(FaultPoint.BeforeInsert), 120L)

    // A wait of zero is still a fault setting that somebody left there.
    FaultHooks.delaysIn(conf) shouldBe Seq(
      FaultPoint.BeforeInsert -> 120L,
      FaultPoint.AfterPublish -> 0L
    )
  }

  test("a delay that is not a number of milliseconds is an error that names the setting") {
    Seq("soon", "-5", "1.5").foreach { text =>
      val conf = new Configuration()
      conf.set(FaultHooks.delayKey(FaultPoint.AfterInsert), text)

      val failure = the[IOException] thrownBy FaultHooks.from(conf)

      failure.getMessage should include("lakehouse.logstore.fault.afterInsert.delayMs")
    }
  }
}
