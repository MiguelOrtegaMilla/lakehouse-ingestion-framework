package lakehouse.ingestion.it.delta

import java.net.URI
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Optional

import scala.jdk.CollectionConverters._

import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.engine.Engine
import io.delta.kernel.utils.CloseableIterable
import io.delta.kernel.{Operation, Table}
import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.logstore.{HeldCommit, RecordingLogStore}
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.sql.{DataFrame, DataFrameWriter, Row}
import org.apache.spark.sql.delta.actions.{Action, CommitInfo, DomainMetadata, SetTransaction}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta 4.4.1 does with a domain of metadata that a commit of its own says, beside the
 * commits of the rows of a table: a contract of Delta, with no code of the engine in it
 * (discovery §17, E12). A domain is where the state of a sequence is saved in its table, by a
 * commit with no rows, before the commit of the rows of its last batch leaves the log; that
 * commit has the transaction of the batch, and says the state in what it says of itself
 * (ADR-0037 §1 and §2).
 *
 * A commit that says a domain is made in two ways here, and each fact is held for both where it
 * is of the commit and not of what reads it:
 *
 *  - '''by Kernel''', whose transaction has a public method for it;
 *  - '''by a transaction of delta-spark''', which has none: the pieces of it that are used are
 *    not of its public interface, and are these, so that a change of any of them fails this
 *    spec, at its compilation or at its tests: `DeltaLog.forTable`, `DeltaLog.startTransaction`,
 *    `OptimisticTransaction.commit(actions, operation)`, the action `DomainMetadata(domain,
 *    configuration, removed)`, `DeltaOperations.ManualUpdate` and `Snapshot.domainMetadata`.
 *
 * The store under both is Delta's own for `file://` with a journal (`RecordingLogStore`), so
 * that a write is held at its commit while another commits under it (`HeldCommit`).
 */
final class DeltaDomainMetadataContractSpec
    extends AnyFunSuite
    with Matchers
    with LocalSparkSuite
    with BeforeAndAfterEach {

  import DeltaDomainMetadataContractSpec._

  override protected def sparkConf: Map[String, String] = Map(
    "spark.delta.logStore.file.impl" -> classOf[RecordingLogStore].getName
  )

  override def beforeEach(): Unit = {
    super.beforeEach()
    RecordingLogStore.reset()
  }

  override def afterEach(): Unit =
    try RecordingLogStore.reset()
    finally super.afterEach()

  private lazy val kernel: Engine = {
    val conf = spark.sessionState.newHadoopConf()
    conf.set("io.delta.kernel.logStore.file.impl", classOf[RecordingLogStore].getName)
    DefaultEngine.create(conf)
  }

  private def rows(from: Long, until: Long): DataFrame = spark.range(from, until).toDF("id")

  /** A table of the ids 0 to 9 that supports the feature: versions 0 and 1. */
  private def created(name: String): String = {
    val path = tablePath(name)
    rows(0L, 10L).write.format("delta").save(path)
    DeltaTable.forPath(spark, path).addFeatureSupport("domainMetadata")
    path
  }

  private def log(path: String): DeltaLog = DeltaLog.forTable(spark, path)

  private def versionOf(path: String): Long = log(path).update().version

  private def bySpark(path: String, domain: String, value: String): Long =
    log(path)
      .startTransaction(None)
      .commit(Seq(DomainMetadata(domain, value, removed = false)), DeltaOperations.ManualUpdate)

  private def byKernel(path: String, domain: String, value: String): Long = {
    val transaction = Table
      .forPath(kernel, path)
      .createTransactionBuilder(kernel, "lakehouse-ingestion/contract", Operation.MANUAL_UPDATE)
      .withDomainMetadataSupported()
      .withMaxRetries(0)
      .build(kernel)
    transaction.addDomainMetadata(domain, value)
    transaction.commit(kernel, CloseableIterable.emptyIterable()).getVersion
  }

  private val writers: Seq[(String, (String, String, String) => Long)] =
    Seq("Kernel" -> byKernel _, "a transaction of delta-spark" -> bySpark _)

  private def domains(path: String): Map[String, String] =
    log(path)
      .update()
      .domainMetadata
      .filterNot(_.removed)
      .map(domain => domain.domain -> domain.configuration)
      .toMap

  private def domainByKernel(path: String, domain: String): Option[String] =
    option(Table.forPath(kernel, path).getLatestSnapshot(kernel).getDomainMetadata(domain))

  private def transactions(path: String): Map[String, Long] = log(path).update().transactions

  private def protocolOf(path: String): (Int, Int, Set[String], Set[String]) = {
    val protocol = log(path).update().protocol
    (
      protocol.minReaderVersion,
      protocol.minWriterVersion,
      protocol.readerFeatures.getOrElse(Set.empty),
      protocol.writerFeatures.getOrElse(Set.empty)
    )
  }

  private def batch(path: String, app: String, number: Long): Unit =
    rows(number * 10, number * 10 + 10).write
      .format("delta")
      .mode("append")
      .option("txnAppId", app)
      .option("txnVersion", number)
      .option("userMetadata", s"""{"batch":$number}""")
      .save(path)

  private def merge(path: String, from: Long, until: Long): Unit =
    DeltaTable
      .forPath(spark, path)
      .as("target")
      .merge(rows(from, until).as("source"), "target.id = source.id")
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute(): Unit

  private def countOf(path: String): Long = spark.read.format("delta").load(path).count()

  private def directoryOf(path: String): Path = Paths.get(URI.create(path))

  private def commitFile(path: String, version: Long): Path =
    directoryOf(path).resolve("_delta_log").resolve(f"$version%020d.json")

  /** The kinds of the actions of a commit, in its order: the first key of each of its lines. */
  private def actionsOf(path: String, version: Long): Seq[String] =
    Files
      .readAllLines(commitFile(path, version))
      .asScala
      .toSeq
      .map(line => line.drop(2).takeWhile(_ != '"'))

  private def userMetadataOf(path: String): Map[Long, String] =
    DeltaTable
      .forPath(spark, path)
      .history()
      .select("version", "userMetadata")
      .collect()
      .toSeq
      .collect { case row if !row.isNullAt(1) => row.getLong(0) -> row.getString(1) }
      .toMap

  test("a table takes a domain once it supports the feature, which is of its writers alone") {
    val path = tablePath("supported")
    rows(0L, 10L).write.format("delta").save(path)
    val before = protocolOf(path)
    info(s"MEASURE the protocol of a table as delta-spark makes it: $before")

    // No domain where the table does not say that it supports them.
    val refused = intercept[Exception](bySpark(path, Orders, """{"batch":1}"""))
    info(s"MEASURE a domain where the feature is not: ${refused.getClass.getSimpleName}")
    refused.getMessage should include("DELTA_DOMAIN_METADATA_NOT_SUPPORTED")
    versionOf(path) shouldBe 0L

    // The feature is asked for by a public method, in a commit of its own.
    DeltaTable.forPath(spark, path).addFeatureSupport("domainMetadata")
    versionOf(path) shouldBe 1L
    val after = protocolOf(path)
    info(s"MEASURE the protocol once the table supports it: $after")
    // Its readers are as they were. Its writers are of version 7, by features: what version 2
    // had is said by name, with the domains.
    after._1 shouldBe before._1
    after._3 shouldBe before._3
    after._2 shouldBe 7
    after._4 shouldBe Set("appendOnly", "invariants", "domainMetadata")

    for (((who, say), index) <- writers.zipWithIndex) withClue(who) {
      val version = say(path, Orders, s"""{"batch":${index + 1}}""")
      version shouldBe index + 2L
      // The commit has what it says of itself and the domain, and no file, metadata or protocol.
      actionsOf(path, version) shouldBe Seq("commitInfo", "domainMetadata")
      domains(path) shouldBe Map(Orders -> s"""{"batch":${index + 1}}""")
      domainByKernel(path, Orders) shouldBe Some(s"""{"batch":${index + 1}}""")
    }
    // The state of a table has the last that was said of each domain.
    bySpark(path, Returns, """{"batch":7}""")
    domains(path) shouldBe Map(Orders -> """{"batch":2}""", Returns -> """{"batch":7}""")
    countOf(path) shouldBe 10L
  }

  test("the write that makes a table as Silver makes one gives it the feature, if it is told to") {
    // The first write of a table of Silver is the rebuild of a batch (ADR-0028 §9): an
    // overwrite of the rows of its source, or of the whole table, under the transaction of the
    // batch. Told the feature as a property of the table that it makes, it makes the table
    // with it (ADR-0037 §5), with rows or with none, and a domain said later changes nothing
    // of what the table is.
    def images(count: Long, v: String): DataFrame =
      spark.range(0L, count).selectExpr(s"'$Shop' AS _source_id", "id", s"'$v' AS v")
    type Told = DataFrameWriter[Row] => DataFrameWriter[Row]
    val ways = Seq[(String, Told)](
      "an overwrite of the rows of its source" ->
        (_.mode("overwrite")
          .partitionBy("_source_id")
          .option("replaceWhere", s"_source_id = '$Shop'")),
      "an overwrite of the whole table" ->
        (_.mode("overwrite").option("partitionOverwriteMode", "static").partitionBy("_source_id"))
    )
    val withTheFeature =
      (1, 7, Set.empty[String], Set("appendOnly", "invariants", "domainMetadata"))
    for (((way, told), index) <- ways.zipWithIndex; count <- Seq(10L, 0L))
      withClue(s"$way, of $count rows: ") {
        val path = tablePath(s"made-as-silver-$index-$count")
        def rebuilt(batch: Long, v: String): Unit =
          told(images(count, v).write.format("delta"))
            .option(Feature, "supported")
            .option("txnAppId", OrdersSilver)
            .option("txnVersion", batch)
            .save(path)

        rebuilt(1L, "a")
        versionOf(path) shouldBe 0L
        protocolOf(path) shouldBe withTheFeature
        transactions(path) shouldBe Map(OrdersSilver -> 1L)
        byKernel(path, Orders, """{"batch":1}""") shouldBe 1L
        actionsOf(path, 1L) shouldBe Seq("commitInfo", "domainMetadata")

        // Told again to a table that has it, it changes nothing of the table: no protocol and
        // no metadata in the commit, which is of the rows and of the transaction.
        rebuilt(2L, "b")
        versionOf(path) shouldBe 2L
        actionsOf(path, 2L) should contain noneOf ("protocol", "metaData")
        protocolOf(path) shouldBe withTheFeature
        domains(path) shouldBe Map(Orders -> """{"batch":1}""")
        transactions(path) shouldBe Map(OrdersSilver -> 2L)
        countOf(path) shouldBe count
      }
  }

  test("what a rebuild writes in place of the rows of a table leaves its feature and its domains") {
    // An overwrite of every row that gives the table another partitioning, with the schema
    // that it has, which the rebuild of a table that its source alone writes makes in a commit
    // of its own (ADR-0028 §9); and the overwrite of the whole table with the schema of its
    // rows, which follows it.
    val path = tablePath("rebuilt-with-a-domain")
    spark
      .range(0L, 10L)
      .selectExpr(s"'$Shop' AS _source_id", "id", "'a' AS v")
      .write
      .format("delta")
      .partitionBy("_source_id")
      .option(Feature, "supported")
      .option("txnAppId", OrdersSilver)
      .option("txnVersion", 1L)
      .save(path)
    byKernel(path, Orders, """{"batch":1}""") shouldBe 1L
    val before = protocolOf(path)

    spark.read
      .format("delta")
      .load(path)
      .write
      .format("delta")
      .mode("overwrite")
      .option("partitionOverwriteMode", "static")
      .partitionBy("v")
      .option("overwriteSchema", "true")
      .save(path)
    versionOf(path) shouldBe 2L
    actionsOf(path, 2L) should contain("metaData")
    actionsOf(path, 2L) should contain noneOf ("protocol", "domainMetadata", "txn")
    log(path).update().metadata.partitionColumns shouldBe Seq("v")

    spark
      .range(0L, 4L)
      .selectExpr(s"'$Shop' AS _source_id", "CAST(id AS STRING) AS id", "'b' AS v")
      .write
      .format("delta")
      .mode("overwrite")
      .option("partitionOverwriteMode", "static")
      .partitionBy("v")
      .option("overwriteSchema", "true")
      .option(Feature, "supported")
      .option("txnAppId", OrdersSilver)
      .option("txnVersion", 2L)
      .save(path)
    versionOf(path) shouldBe 3L
    actionsOf(path, 3L) should contain noneOf ("protocol", "domainMetadata")
    protocolOf(path) shouldBe before
    domains(path) shouldBe Map(Orders -> """{"batch":1}""")
    domainByKernel(path, Orders) shouldBe Some("""{"batch":1}""")
    transactions(path) shouldBe Map(OrdersSilver -> 2L)
    countOf(path) shouldBe 4L
  }

  test("the feature told to a write of a table that is there, and has it not") {
    // A table that was made without the feature, as one of a version of the engine before this
    // one: what a write that is told the feature does to it, by each way that Silver writes.
    def made(name: String): String = {
      val path = tablePath(name)
      spark
        .range(0L, 10L)
        .selectExpr(s"'$Shop' AS _source_id", "id", "'a' AS v")
        .write
        .format("delta")
        .partitionBy("_source_id")
        .save(path)
      path
    }
    val rows = spark.range(0L, 4L).selectExpr(s"'$Shop' AS _source_id", "id", "'b' AS v")
    val ways = Seq[(String, DataFrameWriter[Row] => DataFrameWriter[Row])](
      "an append" -> (_.mode("append")),
      "an overwrite of the rows of a source" ->
        (_.mode("overwrite").option("replaceWhere", s"_source_id = '$Shop'")),
      "an overwrite of the whole table" ->
        (_.mode("overwrite").option("partitionOverwriteMode", "static")),
      "an overwrite of the whole table with the schema of its rows" ->
        (_.mode("overwrite")
          .option("partitionOverwriteMode", "static")
          .option("overwriteSchema", "true"))
    )
    for (((way, told), index) <- ways.zipWithIndex) withClue(s"$way: ") {
      val path = made(s"told-late-$index")
      val before = protocolOf(path)
      told(rows.write.format("delta").partitionBy("_source_id"))
        .option(Feature, "supported")
        .save(path)
      info(s"MEASURE the feature told to $way of a table without it: ${protocolOf(path)}")
      // Delta takes a property of a table from the options of the write that makes it, and
      // from no other: the table is as it was, and takes no domain.
      protocolOf(path) shouldBe before
      actionsOf(path, 1L) should not contain "protocol"
      intercept[Exception](bySpark(path, Orders, """{"batch":1}""")).getMessage should
        include("DELTA_DOMAIN_METADATA_NOT_SUPPORTED")
      // And Kernel reads no domain of it, with no failure: a table that keeps none has none.
      domainByKernel(path, Orders) shouldBe None
    }

    // Nor does a write that takes the place of all that the table is: other columns, another
    // partitioning, and the transaction of a batch, as a rebuild of Silver that makes its
    // table again has them. It changes the metadata of the table, and not its protocol.
    val path = made("told-late-another-schema")
    val before = protocolOf(path)
    spark
      .range(0L, 4L)
      .selectExpr(s"'$Shop' AS _source_id", "id AS key", "id % 2 AS part", "'b' AS text")
      .write
      .format("delta")
      .mode("overwrite")
      .option("partitionOverwriteMode", "static")
      .option("overwriteSchema", "true")
      .partitionBy("part")
      .option(Feature, "supported")
      .option("txnAppId", OrdersSilver)
      .option("txnVersion", 1L)
      .save(path)
    spark.read.format("delta").load(path).columns.toSeq shouldBe
      Seq("_source_id", "key", "part", "text")
    actionsOf(path, 1L) should contain("metaData")
    actionsOf(path, 1L) should not contain "protocol"
    protocolOf(path) shouldBe before
    transactions(path) shouldBe Map(OrdersSilver -> 1L)
    intercept[Exception](bySpark(path, Orders, """{"batch":1}""")).getMessage should
      include("DELTA_DOMAIN_METADATA_NOT_SUPPORTED")
    domainByKernel(path, Orders) shouldBe None
  }

  test("a table that Kernel gives the feature to has it as one that delta-spark gave it to") {
    val path = tablePath("supported-by-kernel")
    rows(0L, 10L).write.format("delta").save(path)

    byKernel(path, Orders, """{"batch":1}""") shouldBe 1L

    // The first commit of Kernel says the protocol with the domain, and the metadata again.
    actionsOf(path, 1L).toSet shouldBe Set("commitInfo", "metaData", "protocol", "domainMetadata")
    protocolOf(path) shouldBe ((1, 7, Set.empty, Set("appendOnly", "invariants", "domainMetadata")))
    byKernel(path, Orders, """{"batch":2}""") shouldBe 2L
    actionsOf(path, 2L) shouldBe Seq("commitInfo", "domainMetadata")
  }

  test("a domain outlives the commit that said it, and what a commit says of itself does not") {
    val path = created("cleaned-up")
    bySpark(path, Orders, """{"batch":1}""") // 2
    batch(path, Orders, 1L) // 3
    byKernel(path, Returns, """{"batch":1}""") // 4
    batch(path, Returns, 1L) // 5
    userMetadataOf(path) shouldBe Map(3L -> """{"batch":1}""", 5L -> """{"batch":1}""")

    // Forty days pass for the commits, more than the thirty that a log keeps them for, and a
    // checkpoint is written, which is when Delta cleans a log up.
    val fortyDaysAgo = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    (0L to 5L).foreach(version =>
      Files.setLastModifiedTime(commitFile(path, version), fortyDaysAgo)
    )
    log(path).checkpoint(log(path).update())
    (0L to 5L).filter(version => Files.exists(commitFile(path, version))) shouldBe Seq(5L)
    DeltaLog.clearCache()

    // The state is read from the checkpoint: the domains and the transactions are in it.
    domains(path) shouldBe Map(Orders -> """{"batch":1}""", Returns -> """{"batch":1}""")
    domainByKernel(path, Orders) shouldBe Some("""{"batch":1}""")
    transactions(path) shouldBe Map(Orders -> 1L, Returns -> 1L)
    // What the commit of a batch said of itself went with its file: of the two, the last.
    userMetadataOf(path) shouldBe Map(5L -> """{"batch":1}""")
  }

  /** The transaction that the commit of `version` has, and what that commit says of itself. */
  private def saidWith(path: String, version: Long): (Option[SetTransaction], Option[String]) = {
    val actions =
      Files.readAllLines(commitFile(path, version)).asScala.toSeq.map(Action.fromJson)
    (
      actions.collectFirst { case transaction: SetTransaction => transaction },
      actions.collectFirst { case info: CommitInfo => info.userMetadata }.flatten
    )
  }

  /** A `MERGE` under the number of a batch, which it takes from the session, as what it says. */
  private def mergedAs(path: String, app: String, number: Long, from: Long, until: Long): Unit = {
    val settings = Seq(
      "spark.databricks.delta.write.txnAppId" -> app,
      "spark.databricks.delta.write.txnVersion" -> number.toString,
      "spark.databricks.delta.commitInfo.userMetadata" -> s"""{"batch":$number}"""
    )
    settings.foreach { case (setting, value) => spark.conf.set(setting, value) }
    try merge(path, from, until)
    finally settings.foreach { case (setting, _) => spark.conf.unset(setting) }
  }

  // The three that follow are what the state of a sequence in the commit of its rows stands on
  // (ADR-0037 §1 and §2).

  test(
    "an append, a MERGE and an append of no rows say what they say of themselves in the commit " +
      "that has their transaction"
  ) {
    val path = created("said-with-its-transaction") // 0 and 1
    batch(path, Orders, 1L) // 2
    mergedAs(path, Orders, 2L, 5L, 25L) // 3
    rows(0L, 0L).write
      .format("delta")
      .mode("append")
      .option("txnAppId", Orders)
      .option("txnVersion", 3L)
      .option("userMetadata", """{"batch":3}""")
      .save(path) // 4

    for ((version, number) <- Seq(2L -> 1L, 3L -> 2L, 4L -> 3L)) {
      val (transaction, said) = saidWith(path, version)
      transaction.map(of => of.appId -> of.version) shouldBe Some(Orders -> number)
      said shouldBe Some(s"""{"batch":$number}""")
    }
    actionsOf(path, 4) should not contain "add"
    versionOf(path) shouldBe 4L
    transactions(path) shouldBe Map(Orders -> 3L)

    // Asked again under a number that the table has, each is skipped whole: no commit, and so
    // nothing that says another thing of that batch.
    mergedAs(path, Orders, 2L, 5L, 45L)
    batch(path, Orders, 3L)
    versionOf(path) shouldBe 4L
    countOf(path) shouldBe 25L
    // And the commit of a transaction is the last one that names its application: found from
    // the end of the log, with no index of it.
    val last = (versionOf(path) to 0L by -1L).find(saidWith(path, _)._1.exists(_.appId == Orders))
    last shouldBe Some(4L)
  }

  test("a transaction says when it was written, and the snapshot has it after a checkpoint") {
    val path = created("when-it-was-written")
    batch(path, Orders, 1L) // 2
    mergedAs(path, Returns, 1L, 5L, 25L) // 3
    def written(app: String): Option[Long] =
      log(path).update().setTransactions.find(_.appId == app).flatMap(_.lastUpdated)

    val ofOrders = written(Orders).getOrElse(fail("the transaction of an append says no time"))
    val ofReturns = written(Returns).getOrElse(fail("the transaction of a MERGE says no time"))
    // It is the time of the writer as it made its commit: that of the file of the commit, and
    // what the commit says of itself, to within what a write takes.
    for ((version, time) <- Seq(2L -> ofOrders, 3L -> ofReturns)) {
      saidWith(path, version)._1.flatMap(_.lastUpdated) shouldBe Some(time)
      val ofTheFile = Files.getLastModifiedTime(commitFile(path, version)).toMillis
      info(s"MEASURE a transaction written ${ofTheFile - time} ms before the file of its commit")
      math.abs(ofTheFile - time) should be < 60000L
    }

    log(path).checkpoint(log(path).update())
    DeltaLog.clearCache()

    written(Orders) shouldBe Some(ofOrders)
    written(Returns) shouldBe Some(ofReturns)
    // A batch after it leaves the time of the other as it was, and has its own.
    batch(path, Orders, 2L)
    written(Returns) shouldBe Some(ofReturns)
    written(Orders).exists(_ >= ofOrders) shouldBe true
  }

  test(
    "a commit older than its table keeps its log for leaves the log at a checkpoint, and its " +
      "transaction and a domain stay"
  ) {
    val path = created("kept-for-a-week") // 0 and 1
    spark.sql(
      s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 7 days')"
    ) // 2
    byKernel(path, Returns, """{"batch":0}""") // 3
    batch(path, Orders, 1L) // 4
    batch(path, Returns, 1L) // 5
    batch(path, Returns, 2L) // 6
    val written = log(path).update().setTransactions.find(_.appId == Orders).flatMap(_.lastUpdated)
    userMetadataOf(path) shouldBe
      Map(4L -> """{"batch":1}""", 5L -> """{"batch":1}""", 6L -> """{"batch":2}""")

    // Nine days pass for the commits before the last, that of the batch of Orders among them:
    // the table keeps its log for seven. A checkpoint is when Delta cleans, and the commits
    // before one go together, once the last of them is old enough (`DeltaErasureContractSpec`).
    val nineDaysAgo = Instant.now().minus(9, ChronoUnit.DAYS)
    (0L to 5L).foreach(version =>
      Files.setLastModifiedTime(
        commitFile(path, version),
        FileTime.from(nineDaysAgo.plusMillis(version))
      )
    )
    log(path).checkpoint(log(path).update())
    val left = (0L to 6L).filter(version => Files.exists(commitFile(path, version)))
    info(s"MEASURE the commits left by a table that keeps its log for seven days: $left")
    left shouldBe Seq(6L)
    DeltaLog.clearCache()

    // The batch of Orders is in its table, with when it was written, and nothing says what its
    // commit said: what is to be kept of it has to be in a domain by then.
    transactions(path) shouldBe Map(Orders -> 1L, Returns -> 2L)
    log(path)
      .update()
      .setTransactions
      .find(_.appId == Orders)
      .flatMap(_.lastUpdated) shouldBe written
    userMetadataOf(path) shouldBe Map(6L -> """{"batch":2}""")
    intercept[Exception](saidWith(path, 4L))
    domains(path) shouldBe Map(Returns -> """{"batch":0}""")
    domainByKernel(path, Returns) shouldBe Some("""{"batch":0}""")
    // And a domain is said to the table after it, and read with the transaction.
    byKernel(path, Orders, """{"batch":1}""") shouldBe 7L
    domains(path) shouldBe Map(Orders -> """{"batch":1}""", Returns -> """{"batch":0}""")
  }

  test("what writes the files of a table again, or deletes them, leaves its domains") {
    val path = created("maintained")
    bySpark(path, Orders, """{"batch":1}""")
    batch(path, Orders, 1L)
    batch(path, Orders, 2L)

    DeltaTable.forPath(spark, path).optimize().executeCompaction(): Unit
    DeltaTable.forPath(spark, path).delete("id < 3")
    spark.sql(s"REORG TABLE delta.`$path` APPLY (PURGE)"): Unit
    DeltaTable.forPath(spark, path).vacuum(): Unit

    domains(path) shouldBe Map(Orders -> """{"batch":1}""")
    transactions(path) shouldBe Map(Orders -> 2L)
    countOf(path) shouldBe 27L
  }

  test("two transactions that say two domains both commit, and of two that say one, one") {
    val path = created("two-writers")
    val orders = log(path).startTransaction(None)
    val returns = log(path).startTransaction(None)
    val ordersAgain = log(path).startTransaction(None)
    def say(domain: String, batch: Int) =
      Seq(DomainMetadata(domain, s"""{"batch":$batch}""", removed = false))

    orders.commit(say(Orders, 1), DeltaOperations.ManualUpdate) shouldBe 2L
    // Another domain, from the version before: no conflict.
    returns.commit(say(Returns, 1), DeltaOperations.ManualUpdate) shouldBe 3L
    // The same domain, from the version before: refused.
    val refused =
      intercept[Exception](ordersAgain.commit(say(Orders, 2), DeltaOperations.ManualUpdate))
    info(s"MEASURE the same domain twice: ${refused.getClass.getSimpleName}")
    refused shouldBe a[java.util.ConcurrentModificationException]
    domains(path) shouldBe Map(Orders -> """{"batch":1}""", Returns -> """{"batch":1}""")
  }

  for ((who, say) <- writers)
    test(s"a domain said by $who under a MERGE, or under an append, fails neither") {
      val path = created(s"under-${who.take(6).trim}")
      batch(path, Returns, 1L) // 2

      // A MERGE of another source is at its commit when the domain is said.
      val merged = HeldCommit.under(versionOf(path) + 1) {
        merge(path, 5L, 25L)
      } {
        say(path, Orders, """{"batch":1}""") shouldBe 3L: Unit
      }
      merged.isSuccess shouldBe true
      versionOf(path) shouldBe 4L
      countOf(path) shouldBe 25L

      // And so is the append of a batch, with its transaction.
      val appended = HeldCommit.under(versionOf(path) + 1) {
        batch(path, Returns, 3L)
      } {
        say(path, Orders, """{"batch":2}""") shouldBe 5L: Unit
      }
      appended.isSuccess shouldBe true
      versionOf(path) shouldBe 6L
      domains(path) shouldBe Map(Orders -> """{"batch":2}""")
      transactions(path) shouldBe Map(Returns -> 3L)
      countOf(path) shouldBe 35L
    }

  for ((who, say) <- writers)
    test(s"a domain said by $who under an OPTIMIZE, or under a DELETE, fails neither") {
      val path = created(s"beside-${who.take(6).trim}")
      batch(path, Returns, 1L) // 2
      batch(path, Returns, 2L) // 3

      // A compaction of the table is at its commit when the domain is said.
      val compacted = HeldCommit.under(versionOf(path) + 1) {
        DeltaTable.forPath(spark, path).optimize().executeCompaction(): Unit
      } {
        say(path, Orders, """{"batch":1}""") shouldBe 4L: Unit
      }
      compacted.isSuccess shouldBe true
      versionOf(path) shouldBe 5L
      countOf(path) shouldBe 30L

      // And so is a DELETE, as an erasure or the expiry of a quarantine makes one.
      val deleted = HeldCommit.under(versionOf(path) + 1) {
        DeltaTable.forPath(spark, path).delete("id < 3")
      } {
        say(path, Orders, """{"batch":2}""") shouldBe 6L: Unit
      }
      deleted.isSuccess shouldBe true
      versionOf(path) shouldBe 7L
      domains(path) shouldBe Map(Orders -> """{"batch":2}""")
      transactions(path) shouldBe Map(Returns -> 2L)
      countOf(path) shouldBe 27L
    }

  test("a table restored to a version of before has the rows of then, and not its state of then") {
    val path = created("restored")
    bySpark(path, Orders, """{"batch":1}""") // 2
    batch(path, Orders, 1L) // 3
    bySpark(path, Orders, """{"batch":2}""") // 4
    batch(path, Orders, 2L) // 5
    countOf(path) shouldBe 30L

    spark.sql(s"RESTORE TABLE delta.`$path` TO VERSION AS OF 3"): Unit

    versionOf(path) shouldBe 6L
    countOf(path) shouldBe 20L
    // A RESTORE takes the files of the table back, and neither its domains nor its
    // transactions: the table says the second batch committed, and has none of its rows.
    domains(path) shouldBe Map(Orders -> """{"batch":2}""")
    transactions(path) shouldBe Map(Orders -> 2L)
    actionsOf(path, 6L).distinct.toSet shouldBe Set("commitInfo", "metaData", "protocol", "remove")
    // What tells it is the commit: it says what it is.
    val restore = DeltaTable.forPath(spark, path).history(1).select("operation").head()
    restore.getString(0) shouldBe "RESTORE"
    // And it says so in its first line, which is what a LogStore is given of a commit before
    // the commit has a version (ADR-0037 §11).
    def firstLineOf(version: Long): String = Files.readAllLines(commitFile(path, version)).get(0)
    firstLineOf(6L) should startWith("{\"commitInfo\":{")
    firstLineOf(6L) should include("\"operation\":\"RESTORE\"")
    "\"operation\":".r.findAllIn(firstLineOf(6L)) should have size 1
    // No other commit of the table says that operation: a write, or the commit of a domain.
    (0L to 5L).map(firstLineOf).filter(_.contains("\"operation\":\"RESTORE\"")) shouldBe empty
    // A batch that is written again under its number is skipped, as one that the table has.
    batch(path, Orders, 2L)
    versionOf(path) shouldBe 6L
    countOf(path) shouldBe 20L

    // A table is restored to a moment by the same operation, under the same name.
    val moment = DeltaTable
      .forPath(spark, path)
      .history()
      .where("version = 5")
      .select("timestamp")
      .head()
      .getTimestamp(0)
    spark.sql(s"RESTORE TABLE delta.`$path` TO TIMESTAMP AS OF '$moment'"): Unit
    versionOf(path) shouldBe 7L
    countOf(path) shouldBe 30L
    firstLineOf(7L) should include("\"operation\":\"RESTORE\"")
    // And by the method of a table, which is the statement by another way.
    DeltaTable.forPath(spark, path).restoreToVersion(3L): Unit
    versionOf(path) shouldBe 8L
    firstLineOf(8L) should include("\"operation\":\"RESTORE\"")
  }

  test("a clone of a version of before has the rows of it and nothing of its state") {
    val path = created("copied")
    bySpark(path, Orders, """{"batch":1}""") // 2
    batch(path, Orders, 1L) // 3
    bySpark(path, Orders, """{"batch":2}""") // 4
    batch(path, Orders, 2L) // 5

    // A clone is another table, made of the files of a version of this one.
    val clone = tablePath("cloned")
    spark.sql(s"CREATE TABLE delta.`$clone` SHALLOW CLONE delta.`$path` VERSION AS OF 3"): Unit

    countOf(clone) shouldBe 20L
    domains(clone) shouldBe Map.empty
    transactions(clone) shouldBe Map.empty
    DeltaTable.forPath(spark, clone).history(1).select("operation").head().getString(0) shouldBe
      "CLONE"
    // And a write that takes the place of every row of a table, and of its schema, leaves the
    // table both: it brings no row back, and is a write as any other.
    rows(0L, 5L).write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .save(path)
    countOf(path) shouldBe 5L
    domains(path) shouldBe Map(Orders -> """{"batch":2}""")
    transactions(path) shouldBe Map(Orders -> 2L)
  }
}

object DeltaDomainMetadataContractSpec {

  /** Two domains, named as the engine names the sequences of two sources. */
  private val Orders = "lakehouse.ingestion/shop.orders/bronze"
  private val Returns = "lakehouse.ingestion/shop.returns/bronze"

  /** A source, and the name of the transactions of its batches of Silver. */
  private val Shop = "shop.orders"
  private val OrdersSilver = "shop.orders/silver"

  /** The property that gives a table the feature as it is made, as delta-spark takes it. */
  private val Feature = "delta.feature.domainMetadata"

  private def option[A](value: Optional[A]): Option[A] =
    if (value.isPresent) Some(value.get) else None
}
