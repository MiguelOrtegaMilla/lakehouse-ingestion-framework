package lakehouse.ingestion.it.delta

import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{CommitInfo, Metadata, Protocol}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta 4.4.1 writes in the `userMetadata` of a commit that changes a table and not its
 * rows, and of what: the facts that the commits of the engine that turn a property of a table
 * on, partition it another way or empty a staging are made to say their run and their batch on
 * (discovery §17, P11.4).
 *
 * A write of rows says it by an option of the write, which the commit of its rows alone takes
 * (`CommitMetadata.WriteOption`). A statement of SQL takes no option: it says what the session
 * it is run in says for every commit (`commitInfo.userMetadata`), which a `MERGE` of the engine
 * sets for itself alone, and takes off when it returns. These tests pin that a statement that
 * sets a property of a table says it in its one commit, and that a setting taken off leaves the
 * next commit saying nothing; that the setting is of a session, and not of a thread; that an
 * overwrite that partitions its table another way takes the option of a write; and what a
 * `VACUUM`, run in a session of its own, says.
 *
 * These are characterisation tests, as those of `DeltaStagingContractSpec` are: they test Delta,
 * and no code of the engine is in them. An upgrade that changes one of these facts fails here,
 * with the name of the assumption that it breaks (ADR-0014, upgrade procedure).
 */
final class DeltaUserMetadataContractSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with LocalSparkSuite {

  import DeltaUserMetadataContractSpec._

  // A VACUUM lists a table in as many tasks as a session lists a source in, ten thousand by
  // default however few files it has (DeltaStagingContractSpec): here in two, as the engine has
  // the VACUUM of its staging do. A session made of this one is built with it too.
  override protected def sparkConf: Map[String, String] = Map(ListedIn -> "2")

  private def rows(from: Long, until: Long): DataFrame =
    spark
      .range(from, until)
      .select(col("id"), (col("id") % 2).as("part"), col("id").cast("string").as("text"))

  /** A table of the ids 0 to 9, at version 0, with the properties given, saying nothing. */
  private def made(name: String, properties: (String, String)*): String = {
    val path = tablePath(name)
    properties
      .foldLeft(rows(0L, 10L).write.format("delta")) { case (writer, (key, value)) =>
        writer.option(key, value)
      }
      .save(path)
    path
  }

  private def log(path: String): DeltaLog = DeltaLog.forTable(spark, path)

  private def version(path: String): Long = log(path).update().version

  /** What the commit of a version says of itself, and what else it holds. */
  private def commitAt(path: String, at: Long): Commit = {
    val actions = log(path).getChanges(at).next()._2
    val info = actions.collectFirst { case info: CommitInfo => info }.value
    Commit(
      info.operation,
      info.userMetadata,
      metadata = actions.exists(_.isInstanceOf[Metadata]),
      protocol = actions.exists(_.isInstanceOf[Protocol])
    )
  }

  private def setProperty(session: SparkSession, path: String, property: String): Unit =
    session
      .sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$property' = 'true')")
      .collect(): Unit

  /** Runs `body` with the session saying `said` for its commits, and takes it off after. */
  private def saying[A](session: SparkSession, said: String)(body: => A): A = {
    session.conf.getOption(SaidByCommits) shouldBe None
    session.conf.set(SaidByCommits, said)
    try body
    finally session.conf.unset(SaidByCommits)
  }

  test("ALTER TABLE SET TBLPROPERTIES says what the session sets for commits, in its one commit") {
    // Change data needs a protocol that a table made with nothing said does not have: the commit
    // that turns it on changes the protocol of the table too, and says it.
    val path = made("change_data")
    saying(spark, Said)(setProperty(spark, path, ChangeData))
    version(path) shouldBe 1L
    commitAt(path, 1L) shouldBe
      Commit(SetProperties, Some(Said), metadata = true, protocol = true)
    log(path).update().metadata.configuration.get(ChangeData) shouldBe Some("true")

    // And the one that turns type widening on, which changes the protocol of the table in the same
    // commit too (DeltaSchemaContractSpec): one commit, which says it.
    saying(spark, Said)(setProperty(spark, path, TypeWidening))
    version(path) shouldBe 2L
    commitAt(path, 2L) shouldBe
      Commit(SetProperties, Some(Said), metadata = true, protocol = true)
  }

  test("a setting taken off leaves the next commit saying nothing, of a statement or of rows") {
    val path = made("taken_off")
    saying(spark, Said)(setProperty(spark, path, ChangeData))
    spark.conf.getOption(SaidByCommits) shouldBe None
    rows(10L, 20L).write.format("delta").mode("append").save(path)
    setProperty(spark, path, TypeWidening)
    (1L to 3L).map(commitAt(path, _).said) shouldBe Seq(Some(Said), None, None)
  }

  test("the setting is of a session, whatever thread commits: another session says nothing") {
    val path = made("of_a_session")
    saying(spark, Said) {
      // A thread of its own, which runs the statement in the session that has the setting, as
      // every statement of the session is run in it, whichever thread runs it.
      val other = new Thread(() => setProperty(spark, path, ChangeData))
      other.start()
      other.join()
      // And another session, made of this one while it has the setting, which it was not built
      // with (DeltaStagingContractSpec).
      setProperty(spark.newSession(), path, TypeWidening)
    }
    commitAt(path, 1L).said shouldBe Some(Said)
    commitAt(path, 2L).said shouldBe None
  }

  test("an overwrite that partitions its table another way says what its write option sets") {
    val path = tablePath("partitioned")
    rows(0L, 10L).write.format("delta").partitionBy("part").save(path)
    spark.read
      .format("delta")
      .load(path)
      .write
      .format("delta")
      .mode("overwrite")
      .partitionBy("text")
      .option("overwriteSchema", "true")
      .option(WriteOption, Said)
      .save(path)
    commitAt(path, 1L) shouldBe Commit(Write, Some(Said), metadata = true)
    log(path).update().metadata.partitionColumns shouldBe Seq("text")
    spark.read.format("delta").load(path).count() shouldBe 10L

    // And where the session says something else for its commits, the option of the write is
    // what the commit says.
    saying(spark, "said by the session") {
      spark.read
        .format("delta")
        .load(path)
        .write
        .format("delta")
        .mode("overwrite")
        .partitionBy("part")
        .option("overwriteSchema", "true")
        .option(WriteOption, Said)
        .save(path)
    }
    commitAt(path, 2L).said shouldBe Some(Said)
  }

  test("a VACUUM in a session of its own says in its two commits what that session sets") {
    val path = made("vacuumed", NoRetention)
    rows(0L, 0L).write.format("delta").mode("overwrite").save(path)
    val before = version(path)
    val own = spark.newSession()
    saying(own, Said) {
      // The table is that of the session of the run, which says nothing.
      spark.conf.getOption(SaidByCommits) shouldBe None
      DeltaTable.forPath(own, path).vacuum(0.0): Unit
    }
    val commits = (before + 1 to version(path)).map(commitAt(path, _))
    commits.map(_.operation) shouldBe Seq(VacuumStart, VacuumEnd)
    commits.map(_.said) shouldBe Seq(Some(Said), Some(Said))

    // And one run in a session that says nothing says nothing, the next time it is emptied.
    rows(0L, 5L).write.format("delta").mode("overwrite").save(path)
    rows(0L, 0L).write.format("delta").mode("overwrite").save(path)
    val after = version(path)
    DeltaTable.forPath(spark.newSession(), path).vacuum(0.0): Unit
    (after + 1 to version(path)).map(commitAt(path, _).said) shouldBe Seq(None, None)
  }
}

object DeltaUserMetadataContractSpec {

  /**
   * What a commit holds: what Delta calls its operation, what it says of itself, and whether it
   * changes the metadata or the protocol of its table.
   */
  final private case class Commit(
      operation: String,
      said: Option[String],
      metadata: Boolean = false,
      protocol: Boolean = false
  )

  /** What the commits of these tests are made to say of themselves. */
  private val Said = """{"run_id":"a run","table_change":"a change"}"""

  /** The setting of a session that says what every commit of it says of itself. */
  private val SaidByCommits = "spark.databricks.delta.commitInfo.userMetadata"

  /** The option of a write that says what its commit says of itself. */
  private val WriteOption = "userMetadata"

  private val ChangeData = "delta.enableChangeDataFeed"
  private val TypeWidening = "delta.enableTypeWidening"

  /** A file that a commit takes away may be deleted at once. */
  private val NoRetention = "delta.deletedFileRetentionDuration" -> "interval 0 hours"

  /** In how many tasks, at the most, a session lists the files of a source. */
  private val ListedIn = "spark.sql.sources.parallelPartitionDiscovery.parallelism"

  /** What Delta calls the operations of these commits. */
  private val SetProperties = "SET TBLPROPERTIES"
  private val Write = "WRITE"
  private val VacuumStart = "VACUUM START"
  private val VacuumEnd = "VACUUM END"
}
