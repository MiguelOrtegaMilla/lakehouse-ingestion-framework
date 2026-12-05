package lakehouse.ingestion.it.logstore

import lakehouse.ingestion.it.support.CapturedLogs
import lakehouse.ingestion.logstore.{FaultHooks, FaultPoint, PostgresLogStore, TableIdentity}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.logging.log4j.Level
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A fault hook left on in a configuration cannot go unnoticed: every LogStore says so when it
 * is created, and a writer says so the first time that it waits at the point. The warnings are read from the logging backend the application runs with, log4j
 * (`CapturedLogs`).
 */
final class FaultHookWarningSpec extends AnyFunSuite with Matchers {

  /** What `PostgresLogStore` logs while `body` runs: the level and the text of each event. */
  private def logged(body: => Unit): Seq[(Level, String)] =
    CapturedLogs.of(classOf[PostgresLogStore])(body)._2.map(line => line.level -> line.message)

  /** Where a table would be, which nothing here writes, and the key that it is coordinated under. */
  private val where = new Path("file:/lake/bronze/orders")
  private val table = TableIdentity.of(where, FileSystem.getLocal(new Configuration()))

  test("a LogStore created with fault hooks configured warns of each: its point and its wait") {
    val conf = new Configuration()
    conf.setLong(FaultHooks.delayKey(FaultPoint.AfterInsert), 150L)
    conf.setLong(FaultHooks.delayKey(FaultPoint.BeforeInsert), 20L)

    val warnings = logged(new PostgresLogStore(conf): Unit)

    warnings.map(_._1) shouldBe Seq(Level.WARN, Level.WARN)
    val texts = warnings.map(_._2)
    texts.head should include("20 ms at beforeInsert")
    texts.head should include("lakehouse.logstore.fault.beforeInsert.delayMs")
    texts.last should include("150 ms at afterInsert")
    texts.last should include("lakehouse.logstore.fault.afterInsert.delayMs")
    texts.foreach(_ should include("every commit waits"))

    // Every LogStore says it again: Delta creates one for each table, and more in tasks.
    logged(new PostgresLogStore(conf): Unit) shouldBe warnings
  }

  test("a LogStore whose fault hooks are of one table says which, as its configuration names it") {
    val conf = new Configuration()
    conf.setLong(FaultHooks.delayKey(FaultPoint.AfterInsert), 150L)
    conf.set(FaultHooks.TableKey, " /lake/bronze/../bronze/orders ")

    val warnings = logged(new PostgresLogStore(conf): Unit)

    warnings.map(_._1) shouldBe Seq(Level.WARN)
    warnings.head._2 should include(
      "every commit of the table at /lake/bronze/../bronze/orders " +
        "(lakehouse.logstore.fault.table) waits 150 ms at afterInsert"
    )
  }

  test("a writer that waits at a point says so the first time, and not after") {
    val conf = new Configuration()
    conf.setLong(FaultHooks.delayKey(FaultPoint.AfterInsert), 5L)
    val hooks = FaultHooks.from(conf)

    val said = CapturedLogs
      .of(classOf[FaultHooks]) {
        hooks.at(FaultPoint.AfterInsert, table)
        hooks.at(FaultPoint.BeforeInsert, table)
        hooks.at(FaultPoint.AfterInsert, table)
      }
      ._2
      .map(line => line.level -> line.message)

    said.map(_._1) shouldBe Seq(Level.WARN)
    // With the table of the commit: a test that holds a process there waits for this line.
    said.head._2 should include(s"A writer waits 5 ms at afterInsert of a commit of $table,")
    said.head._2 should include("lakehouse.logstore.fault.afterInsert.delayMs")
    // Hooks of their own, as another LogStore has, say it again.
    CapturedLogs
      .of(classOf[FaultHooks])(FaultHooks.from(conf).at(FaultPoint.AfterInsert, table))
      ._2 should have size 1
  }

  test("a writer whose waits are of one table says nothing in the commits of another") {
    val conf = new Configuration()
    conf.setLong(FaultHooks.delayKey(FaultPoint.AfterInsert), 5L)
    conf.set(FaultHooks.TableKey, where.toString)
    val hooks = FaultHooks.from(conf)
    val another =
      TableIdentity.of(new Path("file:/lake/_staging/orders"), where.getFileSystem(conf))

    val said = CapturedLogs
      .of(classOf[FaultHooks]) {
        // The commit of the other table comes first, and is not the first wait that is said.
        hooks.at(FaultPoint.AfterInsert, another)
        hooks.at(FaultPoint.AfterInsert, table)
      }
      ._2
      .map(_.message)

    said should have size 1
    said.head should include(s"A writer waits 5 ms at afterInsert of a commit of $table,")
  }

  test("a LogStore created without fault settings says nothing") {
    logged(new PostgresLogStore(new Configuration()): Unit) shouldBe empty
  }

  test("a fault setting that cannot be read is announced too, and does not fail the creation") {
    val conf = new Configuration()
    conf.set(FaultHooks.delayKey(FaultPoint.AfterPublish), "soon")

    val warnings = logged(new PostgresLogStore(conf): Unit)

    warnings.map(_._1) shouldBe Seq(Level.WARN)
    warnings.head._2 should include("lakehouse.logstore.fault.afterPublish.delayMs")
  }
}
