package lakehouse.ingestion.it.bronze

import java.nio.file.{Files, Path => LocalPath}
import java.sql.Timestamp
import java.time.Instant
import java.util.UUID
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.util.Using

import com.fasterxml.jackson.core.json.JsonReadFeature
import com.fasterxml.jackson.core.{JsonProcessingException, StreamReadFeature}
import com.fasterxml.jackson.databind.json.JsonMapper
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode}
import io.circe.Json
import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.SchemaPolicy.{OnMissingColumn, OnNewColumn, OnTypeChange}
import lakehouse.ingestion.core.config.{
  ColumnSpec,
  PathTableLocator,
  RelativePath,
  RootUri,
  SchemaPolicy,
  SourceId,
  SqlIdentifier,
  StatisticsColumns,
  TableLocation
}
import lakehouse.ingestion.core.control.{
  BatchId,
  BatchSeq,
  FailureClass,
  Layer,
  RunId,
  TableChange,
  TxnAppId
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.connector.ReadResult.Part
import lakehouse.ingestion.engine.control.StoredJson
import lakehouse.ingestion.engine.bronze.{BronzeBatch, BronzeWriter}
import lakehouse.ingestion.engine.delta.BatchWrite.{AlreadyThere, Written}
import lakehouse.ingestion.engine.delta.{
  BatchWrite,
  CommitMetadata,
  DeltaTableTransactions,
  Lake,
  SchemaChange,
  TableShape
}
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.it.support.SaidByHand
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import lakehouse.ingestion.logstore.{
  CommitContext,
  EpochNotInForceException,
  NotSaidException,
  WriterEpochs
}
import org.apache.spark.sql.functions.{col, lit, udf}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, Metadata, SetTransaction}
import org.apache.spark.sql.types.{
  DataType,
  DateType,
  IntegerType,
  LongType,
  ShortType,
  StringType,
  StructField,
  StructType,
  TimestampNTZType,
  TimestampType
}
import org.apache.spark.sql.{Column => SparkColumn, DataFrame, Row}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{Assertion, EitherValues, OptionValues}

/**
 * The writer of Bronze on real tables, through the coordinated LogStore (P5.5): what it
 * writes of a batch, that it writes it once, what it refuses before it writes anything, and
 * what it does when another writer changes the table under it.
 */
final class BronzeWriterSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with EitherValues
    with CoordinatedDeltaSuite {

  import BronzeWriterSpec._

  private lazy val lakeDirectory: LocalPath = Files.createDirectories(workDir.resolve("lake"))
  private lazy val root = RootUri.parse(s"file://$lakeDirectory").value
  private lazy val locator = new PathTableLocator(root)
  private lazy val lake = new Lake(root, spark.sessionState.newHadoopConf())
  private lazy val delta = new DeltaTableTransactions(spark)

  private val returns = SourceId.parse("shop.returns").value
  private val orders = SourceId.parse("shop.orders").value
  private val readAt = Instant.parse("2026-11-18T10:15:30.123456Z")

  private def table(name: String): TableLocation = locator.locate(RelativePath.parse(name).value)

  private def batch(source: SourceId, seq: Long, run: RunId = RunId.generate()): BronzeBatch =
    BronzeBatch(
      run,
      source,
      BatchId(TxnAppId.of(source, Layer.Bronze), BatchSeq.of(seq).value),
      readAt,
      SaidByHand.NoWatermark
    )

  /** A writer of the run of a batch, as a run has one. */
  private def writerOf(batch: BronzeBatch): BronzeWriter =
    new BronzeWriter(lake, delta, CommitContext.forRun(batch.run.uuid))

  private def write(
      table: TableLocation,
      batch: BronzeBatch,
      rows: DataFrame,
      policy: SchemaPolicy = SchemaPolicy.Default,
      declared: Map[String, ColumnSpec] = Map.empty,
      parts: Vector[Part] = Vector.empty
  ): BatchWrite.Result =
    writerOf(batch).write(table, batch, rows, policy, declared, parts)

  /** Rows as a read of text gives them: every column a string. */
  private def rows(values: (String, String)*): DataFrame = {
    val session = spark
    import session.implicits._
    values.toDF("id", "amount")
  }

  private def read(table: TableLocation): DataFrame = spark.read.format("delta").load(table.uri)

  private def idsOf(table: TableLocation): Seq[String] =
    read(table).select("id").collect().map(_.getString(0)).sorted.toSeq

  private def refusal(body: => Any): RunFailedException = intercept[RunFailedException](body)

  private def filesUnder(directory: LocalPath): Seq[String] =
    if (!Files.exists(directory)) Nil
    else
      Using.resource(Files.list(directory))(_.iterator.asScala.map(_.getFileName.toString).toList)

  // ---------------------------------------------------------------------------------------------
  // What is written
  // ---------------------------------------------------------------------------------------------

  test(
    "the rows of a batch are written with what the engine says of them, in a commit of the run"
  ) {
    val target = table("bronze/shop/written")
    val first = batch(returns, 1)

    write(target, first, rows("1" -> "10.50", "2" -> "7")) shouldBe Written(
      0,
      conflicts = 0,
      rows = Some(2)
    )

    val written = read(target)
    written.schema.fields.map(field => field.name -> field.dataType).toSeq shouldBe Seq(
      "id" -> StringType,
      "amount" -> StringType,
      "_run_id" -> StringType,
      "_batch_seq" -> LongType,
      "_ingested_at" -> TimestampType,
      "_source_id" -> StringType
    )
    written.orderBy("id").collect().toSeq shouldBe Seq(
      Row("1", "10.50", first.run.toString, 1L, Timestamp.from(readAt), "shop.returns"),
      Row("2", "7", first.run.toString, 1L, Timestamp.from(readAt), "shop.returns")
    )
    // The commit says the same of itself, the table has the transaction of the batch, and the
    // LogStore has the run in the entry of the commit.
    DeltaTable
      .forPath(spark, target.uri)
      .history(1)
      .select("userMetadata")
      .head()
      .getString(0) shouldBe
      CommitMetadata(first.run, returns, first.id, state = Some(first.state)).text
    delta.lastVersion(target, first.id.app) shouldBe Some(1)
    delta.committedAt(target, first.id) shouldBe Some(0)
    entry(target.uri, 0).runId shouldBe Some(first.run.uuid)
  }

  test("the file of a row, its size and its time are written as a read of files gives them") {
    val target = table("bronze/shop/of-its-files")
    val session = spark
    import session.implicits._
    val at = Timestamp.from(Instant.parse("2026-12-30T08:00:00.123Z"))
    val read = Seq(
      ("1", "landing/returns/a.csv", 12L, at, None: Option[String]),
      ("2", "landing/returns/b.csv", 7L, at, None: Option[String])
    ).toDF("id", "_source_file", "_source_file_size", "_source_file_modified_at", "_rescued_data")

    write(target, batch(returns, 1), read) shouldBe Written(0, conflicts = 0, rows = Some(2))

    val written = this.read(target)
    written.columns.toSeq shouldBe Seq(
      "id",
      "_source_file",
      "_source_file_size",
      "_source_file_modified_at",
      "_rescued_data",
      "_run_id",
      "_batch_seq",
      "_ingested_at",
      "_source_id"
    )
    written.schema("_source_file_size").dataType shouldBe LongType
    written.schema("_source_file_modified_at").dataType shouldBe TimestampType
    written
      .select("id", "_source_file", "_source_file_size", "_source_file_modified_at")
      .orderBy("id")
      .collect()
      .toSeq shouldBe Seq(
      Row("1", "landing/returns/a.csv", 12L, at),
      Row("2", "landing/returns/b.csv", 7L, at)
    )
    // They are the engine's, and no column of the source: the policy is not asked about them,
    // and a batch of the same files and one column more adds that column alone.
    val more = Seq(("3", "x", "landing/returns/c.csv", 3L, at, None: Option[String]))
      .toDF(
        "id",
        "note",
        "_source_file",
        "_source_file_size",
        "_source_file_modified_at",
        "_rescued_data"
      )
    val added = write(target, batch(returns, 2), more).asInstanceOf[Written].change
    added.added.map(_.name) shouldBe Vector("note")
  }

  test("the file of a row is written as the read gives it, and what it has in _rescued_data not") {
    val target = table("bronze/shop/from-a-read")
    val session = spark
    import session.implicits._
    val read = Seq(
      ("1", "landing/returns/a.csv", None: Option[String]),
      ("2", "landing/returns/b.csv", Some("""{"extra":"x"}"""))
    )
      .toDF("id", "_source_file", "_rescued_data")

    write(target, batch(returns, 1), read) shouldBe Written(0, conflicts = 0, rows = Some(2))

    this.read(target).columns.toSeq shouldBe
      Seq(
        "id",
        "_source_file",
        "_rescued_data",
        "_run_id",
        "_batch_seq",
        "_ingested_at",
        "_source_id"
      )
    // What is in _rescued_data is the policy's alone (ADR-0025 §2): a read of text gives the
    // column with nothing in it, and anything else that a read had there is not written.
    this
      .read(target)
      .select("id", "_source_file", "_rescued_data")
      .orderBy("id")
      .collect()
      .toSeq shouldBe
      Seq(
        Row("1", "landing/returns/a.csv", null),
        Row("2", "landing/returns/b.csv", null)
      )
  }

  test("a batch that is written again adds nothing, whoever writes it and whatever it brings") {
    val target = table("bronze/shop/again")
    val first = batch(returns, 1)
    write(target, first, rows("1" -> "10")) shouldBe Written(0, conflicts = 0, rows = Some(1))

    // The run again, and then another run that recovers the batch, with rows that are not
    // those of its plan: nothing of either gets in.
    write(target, first, rows("1" -> "10")) shouldBe AlreadyThere(Some(0))
    write(target, batch(returns, 1), rows("9" -> "99")) shouldBe AlreadyThere(Some(0))
    versionOf(target.uri) shouldBe 0

    write(target, batch(returns, 2), rows("2" -> "20")) shouldBe Written(
      1,
      conflicts = 0,
      rows = Some(1)
    )
    // A run that should have stopped comes back with the batch before.
    write(target, batch(returns, 1), rows("9" -> "99")) shouldBe AlreadyThere(Some(0))
    idsOf(target) shouldBe Seq("1", "2")
    versionOf(target.uri) shouldBe 1
  }

  test("two sources of one table have each its batches, under numbers of their own") {
    val target = table("bronze/shop/fan-in")

    write(target, batch(returns, 1), rows("r1" -> "1")) shouldBe Written(
      0,
      conflicts = 0,
      rows = Some(1)
    )
    write(target, batch(orders, 1), rows("o1" -> "1")) shouldBe Written(
      1,
      conflicts = 0,
      rows = Some(1)
    )
    write(target, batch(orders, 2), rows("o2" -> "1")) shouldBe Written(
      2,
      conflicts = 0,
      rows = Some(1)
    )

    read(target).groupBy("_source_id", "_batch_seq").count().collect().toSet shouldBe Set(
      Row("shop.returns", 1L, 1L),
      Row("shop.orders", 1L, 1L),
      Row("shop.orders", 2L, 1L)
    )
  }

  test("a batch of no rows is committed all the same, and the table has it") {
    val target = table("bronze/shop/no-rows")
    write(target, batch(returns, 1), rows("1" -> "10")) shouldBe Written(
      0,
      conflicts = 0,
      rows = Some(1)
    )

    val empty = batch(returns, 2)
    write(target, empty, rows()) shouldBe Written(1, conflicts = 0, rows = Some(0))

    delta.lastVersion(target, empty.id.app) shouldBe Some(2)
    idsOf(target) shouldBe Seq("1")
    write(target, empty, rows("9" -> "99")) shouldBe AlreadyThere(Some(1))
  }

  test("a batch is written by the run whose context the writer has, and by no other") {
    val writer = writerOf(batch(returns, 1))
    an[IllegalArgumentException] should be thrownBy
      writer.write(
        table("bronze/shop/another-run"),
        batch(returns, 1),
        rows("1" -> "10"),
        SchemaPolicy.Default,
        Map.empty,
        Vector.empty
      )
  }

  // ---------------------------------------------------------------------------------------------
  // What is refused, before anything is written
  // ---------------------------------------------------------------------------------------------

  test("rows with a column under a name of the engine's are refused, and nothing is written") {
    val target = table("bronze/shop/reserved")
    val session = spark
    import session.implicits._

    Seq(
      "_run_id",
      "_RUN_ID",
      "_Batch_Seq",
      "_ingested_at",
      "_source_id",
      "_SOURCE_FILE",
      "_Rescued_Data"
    )
      .foreach { name =>
        withClue(name) {
          val refused = refusal(write(target, batch(returns, 1), Seq("1" -> "x").toDF("id", name)))
          refused.failure shouldBe FailureClass.Permanent
          refused.getMessage should include(s"the column $name of the source")
          refused.getMessage should include(s"(${name.toLowerCase}, case aside)")
          refused.getMessage should include("nothing was written")
        }
      }
    Files.exists(directoryOf(target.uri)) shouldBe false
    store.registration(keyOf(target.uri)) shouldBe None
  }

  test("a table that a link takes out of the lake is refused, and nothing is written there") {
    val elsewhere = Files.createDirectories(workDir.resolve("elsewhere"))
    val bronze = Files.createDirectories(lakeDirectory.resolve("bronze/linked"))
    Files.createSymbolicLink(bronze.resolve("out"), elsewhere)
    val target = table("bronze/linked/out/orders")

    val refused = refusal(write(target, batch(orders, 1), rows("1" -> "10")))

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("is not in the lake")
    refused.getMessage should include(elsewhere.toString)
    filesUnder(elsewhere) shouldBe empty
    // Asked alone, as a run asks when it starts.
    refusal(lake.confine(target)).failure shouldBe FailureClass.Permanent
    // A link to a file, where a directory of the lake should be, leads nowhere that is in it.
    Files.createSymbolicLink(bronze.resolve("passwd"), java.nio.file.Paths.get("/etc/passwd"))
    refusal(lake.confine(table("bronze/linked/passwd"))).failure shouldBe FailureClass.Permanent
  }

  test("a link that stays in the lake is written through, and so is a lake that is a link") {
    val bronze = Files.createDirectories(lakeDirectory.resolve("bronze/aliased"))
    val real = Files.createDirectories(bronze.resolve("real"))
    Files.createSymbolicLink(bronze.resolve("alias"), real)

    write(table("bronze/aliased/alias/orders"), batch(orders, 1), rows("1" -> "10")) shouldBe
      Written(0, conflicts = 0, rows = Some(1))
    Files.isDirectory(real.resolve("orders/_delta_log")) shouldBe true

    // The lake of a profile may be a link itself, as to a disk that is mounted elsewhere.
    val linked = Files.createSymbolicLink(workDir.resolve("lake-by-a-link"), lakeDirectory)
    val linkedRoot = RootUri.parse(s"file://$linked").value
    val throughLink = new PathTableLocator(linkedRoot).locate(
      RelativePath.parse("bronze/aliased/real/orders").value
    )
    val second = batch(orders, 2)
    new BronzeWriter(
      new Lake(linkedRoot, spark.sessionState.newHadoopConf()),
      delta,
      CommitContext.forRun(second.run.uuid)
    ).write(
      throughLink,
      second,
      rows("2" -> "20"),
      SchemaPolicy.Default,
      Map.empty,
      Vector.empty
    ) shouldBe Written(
      1,
      conflicts = 0,
      rows = Some(1)
    )
    idsOf(table("bronze/aliased/real/orders")) shouldBe Seq("1", "2")
  }

  test("a table that forgets its transactions is not written to until it keeps them again") {
    val target = table("bronze/shop/forgetful")
    write(target, batch(returns, 1), rows("1" -> "10")) shouldBe Written(
      0,
      conflicts = 0,
      rows = Some(1)
    )
    spark.sql(
      s"ALTER TABLE delta.`${target.uri}` SET TBLPROPERTIES " +
        "('delta.setTransactionRetentionDuration' = 'interval 30 days')"
    ): Unit

    val refused = refusal(write(target, batch(returns, 2), rows("2" -> "20")))

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("delta.setTransactionRetentionDuration")
    versionOf(target.uri) shouldBe 1
    idsOf(target) shouldBe Seq("1")

    spark.sql(
      s"ALTER TABLE delta.`${target.uri}` UNSET TBLPROPERTIES ('delta.setTransactionRetentionDuration')"
    ): Unit
    write(target, batch(returns, 2), rows("2" -> "20")) shouldBe Written(
      3,
      conflicts = 0,
      rows = Some(1)
    )
    idsOf(target) shouldBe Seq("1", "2")
  }

  test(
    "a column under a name that a table cannot have is a permanent failure, with no table made"
  ) {
    val target = table("bronze/shop/bad-name")
    val session = spark
    import session.implicits._

    val refused = refusal(write(target, batch(returns, 1), Seq("1" -> "x").toDF("id", "order id")))

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("the column order id of the source")
    delta.lastVersion(target, TxnAppId.of(returns, Layer.Bronze)) shouldBe None
  }

  // ---------------------------------------------------------------------------------------------
  // The schema policy of the source (ADR-0025)
  // ---------------------------------------------------------------------------------------------

  /** Rows of an `id` and of a value `v` of a type, as a read of a table of a database gives. */
  private def typed(id: String, v: String, of: String): DataFrame =
    spark.sql(s"SELECT '$id' AS id, CAST($v AS $of) AS v")

  private def policy(
      onNewColumn: OnNewColumn = OnNewColumn.Add,
      onMissingColumn: OnMissingColumn = OnMissingColumn.Null,
      onTypeChange: OnTypeChange = OnTypeChange.Fail,
      renames: Map[String, String] = Map.empty
  ): SchemaPolicy =
    SchemaPolicy(
      onNewColumn,
      onMissingColumn,
      onTypeChange,
      scala.collection.immutable.SortedMap.from(renames.map { case (from, to) =>
        from -> SqlIdentifier.parse(to).value
      })
    )

  /** What the commit of a version says of itself. */
  private def says(target: TableLocation, version: Long): String =
    DeltaTable
      .forPath(spark, target.uri)
      .history()
      .where(col("version") === version)
      .select("userMetadata")
      .head()
      .getString(0)

  /** Whether the commit of a version changed the metadata of its table. */
  private def changedTheMetadata(target: TableLocation, version: Long): Boolean =
    DeltaLog
      .forTable(spark, target.uri)
      .getChanges(version)
      .take(1)
      .toSeq
      .flatMap(_._2)
      .exists(_.isInstanceOf[Metadata])

  test("the first batch makes its table as it is read, whatever the policy says") {
    val target = table("bronze/shop/made")
    val strict = policy(OnNewColumn.Fail, OnMissingColumn.Fail, OnTypeChange.Fail)
    write(target, batch(returns, 1), rows("1" -> "10"), strict) shouldBe
      Written(0, conflicts = 0, rows = Some(1))
    read(target).columns.toSeq shouldBe
      Seq("id", "amount", "_run_id", "_batch_seq", "_ingested_at", "_source_id")
  }

  test(
    "rows that change more of their table than a commit says whole are written, and their " +
      "commit says how many columns, and that it is trimmed"
  ) {
    // The commit of a batch says the state of its sequence and what its rows change of the
    // schema of the table in one line, which is read within a limit. A change that does not fit
    // is said by its counts, and the state whole (ADR-0037 §1): no batch that its policy takes
    // is refused for the length of what it adds.
    val target = table("bronze/shop/very_many_added")
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), rows("1" -> "10"))

    // Of long names, so that some hundreds of columns are more than a commit says whole.
    val names = (1 to 400).map(n => f"a_column_${"of_a_name_as_long_as_a_source_gives_" * 5}$n%05d")
    val wide = Seq("2").toDF("id").select(col("id") +: names.map(lit("x").as(_)): _*)
    val second = batch(returns, 2)
    // By a writer that the LogStore holds to the state of the batch, as that of a run is.
    val written = new BronzeWriter(
      lake,
      delta,
      CommitContext.forRun(second.run.uuid),
      held = BatchWrite.Held(None, state = Some(second.state))
    ).write(target, second, wide, SchemaPolicy.Default, Map.empty, Vector.empty)
      .asInstanceOf[Written]
    written.version shouldBe 1L
    read(target).columns.toSeq should contain allElementsOf names
    delta.lastVersion(target, second.id.app) shouldBe Some(2L)

    // The commit: its run, its batch and its state whole, and of the schema how many.
    val said = says(target, 1)
    said.length should be < 2048
    CommitMetadata.stateOf(said) shouldBe Some(second.state)
    CommitMetadata.runOf(said) shouldBe Some(second.run)
    val ofTheSchema = StoredJson.parse(said).value.hcursor.downField("schema")
    ofTheSchema.get[Boolean]("trimmed").value shouldBe true
    ofTheSchema.downField("counts").get[Int]("added").value shouldBe 400
    ofTheSchema.downField("counts").get[Int]("missing").value shouldBe 1
    ofTheSchema.downField("added").failed shouldBe true
    // And the write says the same to its run, which has the names: trimmed, and not unchanged.
    written.change.trimmed shouldBe true
    written.change.isEmpty shouldBe false
    written.change.added.map(_.name) shouldBe names
    written.change.missing shouldBe Vector("amount")

    // A change that fits is said whole, name by name: rows with those columns, and one more.
    val third = batch(returns, 3)
    val some = Seq("3")
      .toDF("id")
      .select(col("id") +: lit("y").as("one_more") +: names.map(lit("x").as(_)): _*)
    val fitting = write(target, third, some).asInstanceOf[Written]
    fitting.change.trimmed shouldBe false
    val whole = StoredJson.parse(says(target, 2)).value.hcursor.downField("schema")
    whole.downField("added").values.value should have size 1
    whole.downField("trimmed").failed shouldBe true
  }

  test(
    "a batch whose state would not be read back of its commit is refused, with nothing written"
  ) {
    // The state is never trimmed: a commit that holds the transaction of a batch and says no
    // state that anything reads is a table that every run is refused (ADR-0037 §3). No
    // connector of the engine has a watermark that long.
    val target = table("bronze/shop/a_state_too_long")
    write(target, batch(returns, 1), rows("1" -> "10"))
    val long = SaidByHand.NoWatermark.copy(
      watermark = Some(Json.obj("value" -> Json.fromString("w" * 70000)))
    )
    val second = batch(returns, 2).copy(state = long)
    val refused = refusal(write(target, second, rows("2" -> "20")))
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include(s"the commit of ${second.id} to ${target.uri} would say")
    refused.getMessage should include("Nothing was written, and the batch stays planned")
    refused.getMessage should not include "on_new_column"
    // Nothing of it is in the table: no commit, no transaction.
    DeltaLog.forTable(spark, target.uri).update().version shouldBe 0L
    delta.lastVersion(target, second.id.app) shouldBe Some(1L)
  }

  test("a write held to a state that its commit does not say writes nothing, at no version") {
    // The run gives the state to the write twice: in the batch, which the commit says, and in
    // what the commit is held to, which the LogStore looks for in the commit as Delta wrote it
    // (ADR-0037 §1). A write whose commit says another state than it is held to gets no version.
    val target = table("bronze/shop/held_to_its_state")
    write(target, batch(returns, 1), rows("1" -> "10"))
    val second = batch(returns, 2)
    val moved = second.state.copy(watermark = Some(Json.obj("value" -> Json.fromInt(7))))
    def heldTo(state: CommitMetadata.State) = new BronzeWriter(
      lake,
      delta,
      CommitContext.forRun(second.run.uuid),
      held = BatchWrite.Held(None, state = Some(state))
    )

    val failure = intercept[Exception](
      heldTo(moved)
        .write(target, second, rows("2" -> "20"), SchemaPolicy.Default, Map.empty, Vector.empty)
    )
    causesOf(failure).collectFirst { case e: NotSaidException => e.expected } shouldBe
      Some(moved.said)
    DeltaLog.forTable(spark, target.uri).update().version shouldBe 0L
    idsOf(target) shouldBe Seq("1")
    delta.lastVersion(target, second.id.app) shouldBe Some(1L)

    // Held to the state that it says, it is written; and so is its transaction alone.
    heldTo(second.state)
      .write(target, second, rows("2" -> "20"), SchemaPolicy.Default, Map.empty, Vector.empty)
      .asInstanceOf[Written]
      .version shouldBe 1L
    val third = batch(returns, 3)
    an[Exception] should be thrownBy new BronzeWriter(
      lake,
      delta,
      CommitContext.forRun(third.run.uuid),
      held = BatchWrite.Held(None, state = Some(moved))
    ).transactionAlone(target, third, spark)
    delta.lastVersion(target, third.id.app) shouldBe Some(2L)
    new BronzeWriter(
      lake,
      delta,
      CommitContext.forRun(third.run.uuid),
      held = BatchWrite.Held(None, state = Some(third.state))
    ).transactionAlone(target, third, spark).value.asInstanceOf[Written].version shouldBe 2L
    idsOf(target) shouldBe Seq("1", "2")
  }

  test("under add, a new column goes at the end of the table, in the commit of the rows") {
    val target = table("bronze/shop/added")
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), rows("1" -> "10"))

    val more = Seq(("2", "20", "a note")).toDF("id", "amount", "note")
    val added = SchemaChange.Unchanged.copy(added = Vector(StructField("note", StringType)))
    val second = batch(returns, 2)
    write(target, second, more) shouldBe
      Written(1, conflicts = 0, rows = Some(1), change = added)

    // At the end of the table, after the columns of the engine, as Delta adds one (P9.1).
    read(target).columns.toSeq shouldBe
      Seq("id", "amount", "_run_id", "_batch_seq", "_ingested_at", "_source_id", "note")
    read(target).select("id", "note").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", null), Row("2", "a note"))
    // The commit of the rows is the commit of the change, and says it, by names and types.
    changedTheMetadata(target, 1) shouldBe true
    says(target, 1) shouldBe
      CommitMetadata(second.run, returns, second.id, added, state = Some(second.state)).text
    says(target, 1) should include(""""schema":{"added":[{"name":"note","type":"STRING"}]""")
  }

  test(
    "a compaction that Delta makes after a write that changed the table is not held to its base"
  ) {
    // Auto compaction, which a table or a session may turn on, runs in the operation of the
    // write, after its commit: on its thread, and within its base. It compacts the table as the
    // commit of the write left it, and was not shaped against the version that the rows were.
    val target = table("bronze/shop/compacted")
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), rows("1" -> "10"))
    write(target, batch(returns, 2), rows("2" -> "20"))
    val third = batch(returns, 3)
    val compacting = Seq(
      "spark.databricks.delta.autoCompact.enabled" -> "true",
      "spark.databricks.delta.autoCompact.minNumFiles" -> "2"
    )
    compacting.foreach { case (key, value) => spark.conf.set(key, value) }
    val written =
      try write(target, third, Seq(("3", "30", "a note")).toDF("id", "amount", "note"))
      finally compacting.foreach { case (key, _) => spark.conf.unset(key) }

    val added = SchemaChange.Unchanged.copy(added = Vector(StructField("note", StringType)))
    written shouldBe Written(2, conflicts = 0, rows = Some(1), change = added)
    // The commit of the rows names its base; the compaction after it names none, and is the run's.
    entry(target.uri, 2).basedOn shouldBe Some(1L)
    DeltaTable.forPath(spark, target.uri).history(1).select("version", "operation").head() shouldBe
      Row(3L, "OPTIMIZE")
    entry(target.uri, 3).basedOn shouldBe None
    entry(target.uri, 3).runId shouldBe Some(third.run.uuid)
    read(target).select("id", "note").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", null), Row("2", null), Row("3", "a note"))
  }

  test("under fail, a new column is refused, with its ways on, and nothing is written") {
    val target = table("bronze/shop/no-new")
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), rows("1" -> "10"))

    val more = Seq(("2", "20", "a note")).toDF("id", "amount", "note")
    val refused =
      refusal(write(target, batch(returns, 2), more, policy(onNewColumn = OnNewColumn.Fail)))

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("the column note (STRING) of the read of")
    refused.getMessage should include("schema.on_new_column: fail")
    refused.getMessage should include("schema.renames")
    refused.getMessage should include("landing zone")
    versionOf(target.uri) shouldBe 0
  }

  test("the session decides nothing of a table: what a write changes is what its policy says") {
    val target = table("bronze/shop/schema")
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), rows("1" -> "10"))

    val autoMerge = "spark.databricks.delta.schema.autoMerge.enabled"
    spark.conf.set(autoMerge, "true")
    try {
      val more = Seq(("2", "20", "a note")).toDF("id", "amount", "note")
      refusal(
        write(target, batch(returns, 2), more, policy(onNewColumn = OnNewColumn.Fail))
      ).failure shouldBe FailureClass.Permanent

      // Text in the table, a number in the rows: no widening, under any policy.
      val anotherType = Seq(("2", 20L)).toDF("id", "amount")
      val widen = policy(onTypeChange = OnTypeChange.Widen)
      refusal(write(target, batch(returns, 2), anotherType, widen)).getMessage should include(
        "which is no widening that the engine makes"
      )
    } finally spark.conf.unset(autoMerge)

    read(target).columns.toSeq shouldBe
      Seq("id", "amount", "_run_id", "_batch_seq", "_ingested_at", "_source_id")
    versionOf(target.uri) shouldBe 0
  }

  test("under null, a column that the rows lack has nothing in them, and the commit says it") {
    val target = table("bronze/shop/missing")
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), rows("1" -> "10"))

    val missing = SchemaChange.Unchanged.copy(missing = Vector("amount"))
    write(target, batch(returns, 2), Seq("2").toDF("id")) shouldBe
      Written(1, conflicts = 0, rows = Some(1), change = missing)
    read(target).select("id", "amount").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", "10"), Row("2", null))
    changedTheMetadata(target, 1) shouldBe false
    says(target, 1) should include(""""missing":["amount"]""")

    val refused = refusal(
      write(
        target,
        batch(returns, 3),
        Seq("3").toDF("id"),
        policy(onMissingColumn = OnMissingColumn.Fail)
      )
    )
    refused.getMessage should include("schema.on_missing_column: fail")
    versionOf(target.uri) shouldBe 1
  }

  test("a type narrower than its column is cast to it, and changes nothing of the table") {
    val target = table("bronze/shop/narrower")
    write(target, batch(orders, 1), typed("1", "9000000000", "BIGINT"))

    write(target, batch(orders, 2), typed("2", "7", "INT")) shouldBe
      Written(1, conflicts = 0, rows = Some(1))
    read(target).schema("v").dataType shouldBe LongType
    read(target).select("id", "v").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", 9000000000L), Row("2", 7L))
    changedTheMetadata(target, 1) shouldBe false
    says(target, 1) should not include "schema"
  }

  test("under fail, a wider type is refused, and the column keeps its type") {
    val target = table("bronze/shop/wider")
    write(target, batch(orders, 1), typed("1", "7", "INT"))

    val refused = refusal(write(target, batch(orders, 2), typed("2", "9000000000", "BIGINT")))
    refused.getMessage should include("the column v is INT in the table and BIGINT in the read")
    refused.getMessage should include("schema.on_type_change: fail")
    read(target).schema("v").dataType shouldBe IntegerType
  }

  test("a short that Delta would widen to an int by itself is refused under fail") {
    val target = table("bronze/shop/short")
    write(target, batch(orders, 1), typed("1", "7", "SMALLINT"))

    refusal(write(target, batch(orders, 2), typed("2", "70000", "INT"))).getMessage should include(
      "schema.on_type_change: fail"
    )
    read(target).schema("v").dataType shouldBe ShortType
  }

  // ---------------------------------------------------------------------------------------------
  // Under widen (ADR-0025 §3, §4)
  // ---------------------------------------------------------------------------------------------

  private val Widen = policy(onTypeChange = OnTypeChange.Widen)

  /** What a table says of type widening, as the property is set: none, if it is not. */
  private def typeWideningOf(target: TableLocation): Option[String] =
    DeltaLog
      .forTable(spark, target.uri)
      .update()
      .metadata
      .configuration
      .get(
        "delta.enableTypeWidening"
      )

  /** The transactions that the commit of a version names. */
  private def transactionsIn(target: TableLocation, version: Long): Seq[SetTransaction] =
    DeltaLog
      .forTable(spark, target.uri)
      .getChanges(version)
      .take(1)
      .toSeq
      .flatMap(_._2)
      .collect { case txn: SetTransaction => txn }

  /** What Delta records on a column of its schema of the changes of its type, from and to. */
  private def typeChangesOf(target: TableLocation, column: String): Seq[(String, String)] = {
    val schema = DataType
      .fromJson(DeltaLog.forTable(spark, target.uri).update().metadata.schemaString)
      .asInstanceOf[org.apache.spark.sql.types.StructType]
    val field = schema(column).metadata
    if (!field.contains("delta.typeChanges")) Nil
    else
      field
        .getMetadataArray("delta.typeChanges")
        .toSeq
        .map(change => change.getString("fromType") -> change.getString("toType"))
  }

  private def featuresOf(target: TableLocation): Set[String] = {
    val protocol = DeltaLog.forTable(spark, target.uri).update().protocol
    protocol.readerFeatureNames ++ protocol.writerFeatureNames
  }

  private def widening(column: String, from: String, to: String): SchemaChange =
    SchemaChange.Unchanged.copy(widened =
      Vector(SchemaChange.Widening(column, DataType.fromDDL(from), DataType.fromDDL(to)))
    )

  test("the first widening turns type widening on, in a commit of its own, before its rows") {
    val target = table("bronze/shop/widened")
    write(target, batch(orders, 1), typed("1", "7", "SMALLINT"), Widen)
    typeWideningOf(target) shouldBe None

    // A short to an int, which Delta would widen by itself without the feature, turns it on,
    // and the write says that it did.
    val second = batch(orders, 2)
    val widened = widening("v", "SMALLINT", "INT")
    write(target, second, typed("2", "70000", "INT"), Widen) shouldBe
      Written(2, conflicts = 0, rows = Some(1), change = widened, typeWideningTurnedOn = true)

    // Version 1: the property and the protocol that it needs, with no batch in it, by the run.
    typeWideningOf(target) shouldBe Some("true")
    val protocol = DeltaLog.forTable(spark, target.uri).update().protocol
    (protocol.minReaderVersion, protocol.minWriterVersion) shouldBe ((3, 7))
    protocol.readerFeatureNames should contain("typeWidening")
    changedTheMetadata(target, 1) shouldBe true
    transactionsIn(target, 1) shouldBe empty
    entry(target.uri, 1).runId shouldBe Some(second.run.uuid)

    // Version 2: the rows, which widen the column, and say so. Delta records it on the column.
    // Each commit names the version that it was shaped against: the rows, the one that turned
    // type widening on, and so are not refused for it (ADR-0026).
    (entry(target.uri, 1).basedOn, entry(target.uri, 2).basedOn) shouldBe ((Some(0L), Some(1L)))
    transactionsIn(target, 2).map(_.version) shouldBe Seq(2L)
    says(target, 2) shouldBe
      CommitMetadata(second.run, orders, second.id, widened, state = Some(second.state)).text
    read(target).schema("v").dataType shouldBe IntegerType
    typeChangesOf(target, "v") shouldBe Seq("short" -> "integer")
    read(target).select("id", "v").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", 7), Row("2", 70000))
  }

  test("a table that has type widening on widens with no other commit, inside a struct too") {
    val target = table("bronze/shop/widened-again")
    def rows(id: String, v: String, of: String): DataFrame =
      spark.sql(
        s"SELECT '$id' AS id, CAST($v AS $of) AS v, named_struct('a', CAST($v AS $of)) AS s"
      )
    write(target, batch(orders, 1), rows("1", "7", "SMALLINT"), Widen)
    write(target, batch(orders, 2), typed("2", "70000", "INT"), Widen) shouldBe a[Written]
    versionOf(target.uri) shouldBe 2

    // A change within the column, said by its path (ADR-0027 §6), by a write that found type
    // widening on, and did not turn it on.
    val inStruct = SchemaChange.Unchanged.copy(within =
      SchemaChange.Within.Empty.copy(widened =
        Vector(
          SchemaChange.Within.Widened(
            SchemaChange.Inside("s", Vector(SchemaChange.Step.Field("a"))),
            ShortType,
            IntegerType
          )
        )
      )
    )
    write(target, batch(orders, 3), rows("3", "70001", "INT"), Widen) shouldBe
      Written(3, conflicts = 0, rows = Some(1), change = inStruct)
    transactionsIn(target, 3).map(_.version) shouldBe Seq(3L)
    read(target).schema("s").dataType shouldBe DataType.fromDDL("STRUCT<a: INT>")
    read(target).select("id", "s.a").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", 7), Row("2", null), Row("3", 70001))
  }

  // ---------------------------------------------------------------------------------------------
  // Within a column: a value given the shape of its table by the names of its fields (ADR-0027)
  // ---------------------------------------------------------------------------------------------

  /** A change within columns alone, each field by the texts of its path. */
  private def within(
      added: Seq[(String, Seq[String], DataType)] = Nil,
      widened: Seq[(String, Seq[String], DataType, DataType)] = Nil,
      rescued: Seq[(String, Seq[String])] = Nil,
      missing: Seq[(String, Seq[String])] = Nil
  ): SchemaChange.Within = {
    import SchemaChange.{Inside, Step, Within}
    def at(column: String, path: Seq[String]): Inside = Inside(
      column,
      path.toVector.map {
        case "{element}" => Step.Element
        case "{key}" => Step.Key
        case "{value}" => Step.Value
        case name => Step.Field(name)
      }
    )
    Within(
      added.toVector.map { case (c, p, t) => Within.Added(at(c, p), t) },
      widened.toVector.map { case (c, p, f, t) => Within.Widened(at(c, p), f, t) },
      rescued.toVector.map { case (c, p) => at(c, p) },
      missing.toVector.map { case (c, p) => at(c, p) }
    )
  }

  /** A table of a struct, an array of structs and a map of structs, each of the fields `a, b`. */
  private def nested(name: String): TableLocation = {
    val target = table(name)
    write(
      target,
      batch(orders, 1),
      spark.sql(
        "SELECT '1' AS id, named_struct('a', 'A1', 'b', 'B1') AS s, " +
          "array(named_struct('a', 'A1', 'b', 'B1')) AS l, " +
          "map('k', named_struct('a', 'A1', 'b', 'B1')) AS m"
      )
    )
    target
  }

  test("a struct with its fields in another order reaches the table with each value in its field") {
    // Of one type, so that a cast, which Spark makes by the place of a field, would give each
    // value to the other field without a word; within an array and a map too.
    val target = nested("bronze/shop/reordered")
    write(
      target,
      batch(orders, 2),
      spark.sql(
        "SELECT '2' AS id, named_struct('b', 'B2', 'a', 'A2') AS s, " +
          "array(named_struct('b', 'B2', 'a', 'A2'), CAST(NULL AS STRUCT<b: STRING, a: STRING>)) " +
          "AS l, map('k', named_struct('b', 'B2', 'a', 'A2')) AS m"
      )
    ) shouldBe Written(1, conflicts = 0, rows = Some(1))

    read(target).schema.simpleString should include(
      "s:struct<a:string,b:string>,l:array<struct<a:string,b:string>>," +
        "m:map<string,struct<a:string,b:string>>"
    )
    read(target)
      .selectExpr("id", "s.a", "s.b", "l[0].a", "l[0].b", "get(l, 1)", "m['k'].a", "m['k'].b")
      .orderBy("id")
      .collect()
      .toSeq shouldBe Seq(
      Row("1", "A1", "B1", "A1", "B1", null, "A1", "B1"),
      Row("2", "A2", "B2", "A2", "B2", null, "A2", "B2")
    )
  }

  test("under add, a field within a struct, an array and a map is added, where it is in the read") {
    val target = nested("bronze/shop/added-within")
    val second = batch(orders, 2)
    val change = SchemaChange.Unchanged.copy(within =
      within(added =
        Seq(
          ("s", Seq("c"), IntegerType),
          ("l", Seq("{element}", "c"), IntegerType),
          ("m", Seq("{value}", "c"), IntegerType)
        )
      )
    )
    write(
      target,
      second,
      spark.sql(
        "SELECT '2' AS id, named_struct('c', 3, 'b', 'B2', 'a', 'A2') AS s, " +
          "array(named_struct('a', 'A2', 'c', 3, 'b', 'B2')) AS l, " +
          "map('k', named_struct('c', 3, 'a', 'A2', 'b', 'B2')) AS m"
      )
    ) shouldBe Written(1, conflicts = 0, rows = Some(1), change = change)

    says(target, 1) shouldBe
      CommitMetadata(second.run, orders, second.id, change, state = Some(second.state)).text
    read(target).schema.simpleString should include(
      "s:struct<a:string,b:string,c:int>,l:array<struct<a:string,b:string,c:int>>," +
        "m:map<string,struct<a:string,b:string,c:int>>"
    )
    read(target)
      .selectExpr("id", "s.a", "s.b", "s.c", "l[0].a", "l[0].c", "m['k'].b", "m['k'].c")
      .orderBy("id")
      .collect()
      .toSeq shouldBe Seq(
      Row("1", "A1", "B1", null, "A1", null, "B1", null),
      Row("2", "A2", "B2", 3, "A2", 3, "B2", 3)
    )
  }

  test("under null, a field that the rows lack has nothing in it, and the commit says it missing") {
    val target = nested("bronze/shop/missing-within")
    val change = SchemaChange.Unchanged.copy(within =
      within(missing =
        Seq(("s", Seq("b")), ("l", Seq("{element}", "b")), ("m", Seq("{value}", "b")))
      )
    )
    write(
      target,
      batch(orders, 2),
      spark.sql(
        "SELECT '2' AS id, named_struct('a', 'A2') AS s, array(named_struct('a', 'A2')) AS l, " +
          "map('k', named_struct('a', 'A2')) AS m"
      )
    ) shouldBe Written(1, conflicts = 0, rows = Some(1), change = change)

    read(target)
      .selectExpr("id", "s.a", "s.b", "l[0].a", "l[0].b", "m['k'].a", "m['k'].b")
      .orderBy("id")
      .collect()
      .toSeq shouldBe Seq(
      Row("1", "A1", "B1", "A1", "B1", "A1", "B1"),
      Row("2", "A2", null, "A2", null, "A2", null)
    )
    // A null stays null: of a struct, an array, an element and a map.
    write(
      target,
      batch(orders, 3),
      spark.sql(
        "SELECT '3' AS id, CAST(NULL AS STRUCT<a: STRING>) AS s, " +
          "array(CAST(NULL AS STRUCT<a: STRING>)) AS l, " +
          "CAST(NULL AS MAP<STRING, STRUCT<a: STRING>>) AS m"
      )
    ) shouldBe a[Written]
    read(target).where("id = '3'").selectExpr("s", "l[0]", "m").head() shouldBe Row(
      null,
      null,
      null
    )
  }

  test("under rescue, the leaves that the table does not have are rescued by their path") {
    val target = nested("bronze/shop/rescued-within")
    val change = SchemaChange.Unchanged.copy(
      rescuedData = true,
      within = within(rescued =
        Seq(("s", Seq("x")), ("l", Seq("{element}", "c")), ("m", Seq("{value}", "e")))
      )
    )
    write(
      target,
      batch(orders, 2),
      spark.sql(
        """SELECT * FROM VALUES
          |  ('2', named_struct('a', 'A2', 'x', 'p', 'b', 'B2'),
          |   array(named_struct('a', 'A2', 'b', 'B2', 'c', 3),
          |         named_struct('a', 'A3', 'b', 'B3', 'c', CAST(NULL AS INT))),
          |   map('k', named_struct('e', 'q', 'a', 'A2', 'b', 'B2'),
          |       'j', named_struct('e', CAST(NULL AS STRING), 'a', 'A4', 'b', 'B4'))),
          |  ('3', named_struct('a', 'A5', 'x', CAST(NULL AS STRING), 'b', 'B5'),
          |   array(named_struct('a', 'A5', 'b', 'B5', 'c', CAST(NULL AS INT))),
          |   map('k', named_struct('e', CAST(NULL AS STRING), 'a', 'A5', 'b', 'B5')))
          |  AS t(id, s, l, m)""".stripMargin
      ),
      Rescue
    ) shouldBe Written(1, conflicts = 0, rows = Some(2), change = change)

    // The table is as it was, with _rescued_data, and each value of it in its field.
    read(target).schema("s").dataType shouldBe DataType.fromDDL("STRUCT<a: STRING, b: STRING>")
    read(target)
      .selectExpr("id", "s.a", "s.b", "get(l, 1).a", "m['j'].b", "_rescued_data")
      .orderBy("id")
      .collect()
      .toSeq shouldBe Seq(
      Row("1", "A1", "B1", null, null, null),
      // Only the leaves, an array of the same length, a map by the keys that have some.
      Row(
        "2",
        "A2",
        "B2",
        "A3",
        "B4",
        """{"s":{"x":"p"},"l":[{"c":3},null],"m":{"k":{"e":"q"}}}"""
      ),
      // A row with nothing rescued has nothing there, and no object or list with nothing in it.
      Row("3", "A5", "B5", null, null, null)
    )
  }

  test("under rescue, a struct of very many fields that its table does not have is rescued") {
    // Found in E12, a fault of 1.0.0: whether a struct has a leaf to rescue was asked of its
    // fields one after the other, a condition as deep as they are many, which Spark walks by a
    // call for each level (`Conditions`).
    val target = table("bronze/shop/rescued-wide")
    write(target, batch(orders, 1), spark.sql("SELECT '1' AS id, named_struct('a', 'A1') AS s"))
    val fields = (1 to ManyFields).map(n => f"x_$n%05d")
    // Rows as a read gives them, each value under its field: a struct written out in a
    // statement is copied by Spark into each place that asks it for a field.
    val ofTheRead = DataType.fromDDL(
      s"id STRING, s STRUCT<a: STRING, ${fields.map(field => s"$field: STRING").mkString(", ")}>"
    )
    def row(id: Int, last: String): Row =
      Row(id.toString, Row.fromSeq(s"A$id" +: fields.init.map(_ => null) :+ last))

    val result = write(
      target,
      batch(orders, 2),
      spark
        .createDataFrame(Seq(row(2, "p"), row(3, null)).asJava, ofTheRead.asInstanceOf[StructType]),
      Rescue
    )

    result match {
      case done: Written =>
        done.rows shouldBe Some(2L)
        done.change.within.rescued.map(_.column).distinct shouldBe Vector("s")
        done.change.within.rescued should have size ManyFields.toLong
      case other => fail(s"the batch was not written by this write: $other")
    }
    read(target).schema("s").dataType shouldBe DataType.fromDDL("STRUCT<a: STRING>")
    // The one leaf that has something, of the last field asked; and a row with none has nothing.
    read(target).selectExpr("id", "s.a", "_rescued_data").orderBy("id").collect().toSeq shouldBe
      Seq(
        Row("1", "A1", null),
        Row("2", "A2", s"""{"s":{"${fields.last}":"p"}}"""),
        Row("3", "A3", null)
      )
  }

  test(
    "a field widened within a struct of fields in another order, and a key of a map, are widened"
  ) {
    val target = table("bronze/shop/widened-within")
    write(
      target,
      batch(orders, 1),
      spark.sql(
        "SELECT '1' AS id, named_struct('a', CAST(1 AS INT), 'b', 'B1') AS s, " +
          "map(CAST(1 AS INT), 'x') AS m"
      ),
      Widen
    )
    val change = SchemaChange.Unchanged.copy(within =
      within(widened =
        Seq(("s", Seq("a"), IntegerType, LongType), ("m", Seq("{key}"), IntegerType, LongType))
      )
    )
    write(
      target,
      batch(orders, 2),
      spark.sql(
        "SELECT '2' AS id, named_struct('b', 'B2', 'a', CAST(5000000000 AS BIGINT)) AS s, " +
          "map(CAST(5000000000 AS BIGINT), 'y') AS m"
      ),
      Widen
    ) shouldBe Written(2, conflicts = 0, rows = Some(1), change, typeWideningTurnedOn = true)

    typeWideningOf(target) shouldBe Some("true")
    read(target).schema("s").dataType shouldBe DataType.fromDDL("STRUCT<a: BIGINT, b: STRING>")
    read(target).schema("m").dataType shouldBe DataType.fromDDL("MAP<BIGINT, STRING>")
    read(target)
      .selectExpr("id", "s.a", "s.b", "map_keys(m)[0]")
      .orderBy("id")
      .collect()
      .toSeq shouldBe
      Seq(Row("1", 1L, "B1", 1L), Row("2", 5000000000L, "B2", 5000000000L))
  }

  test("type widening set off by an operator is not set on again: the widening is refused") {
    val target = table("bronze/shop/widening-off")
    write(target, batch(orders, 1), typed("1", "7", "SMALLINT"), Widen)
    spark
      .sql(
        s"ALTER TABLE delta.`${target.uri}` " +
          "SET TBLPROPERTIES ('delta.enableTypeWidening' = 'false')"
      )
      .collect(): Unit

    val refused = refusal(write(target, batch(orders, 2), typed("2", "70000", "INT"), Widen))
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("widen v from SMALLINT to INT")
    refused.getMessage should include("has type widening set off")
    refused.getMessage should include("schema.renames")
    versionOf(target.uri) shouldBe 1
    typeWideningOf(target) shouldBe Some("false")
    read(target).schema("v").dataType shouldBe ShortType
  }

  test("a table that the feature was taken off is as one that never widened, unless set off") {
    val target = table("bronze/shop/widening-dropped")
    write(target, batch(orders, 1), typed("1", "7", "SMALLINT"), Widen)
    write(target, batch(orders, 2), typed("2", "70000", "INT"), Widen) shouldBe a[Written]
    def alter(change: String): Unit =
      spark.sql(s"ALTER TABLE delta.`${target.uri}` $change").collect(): Unit

    // Taken off by an operator, the feature goes with its property (P9.1).
    alter("DROP FEATURE typeWidening")
    typeWideningOf(target) shouldBe None
    featuresOf(target) should not contain "typeWidening"

    // Set off as well, the table keeps it off: a widening is refused, and nothing is committed.
    alter("SET TBLPROPERTIES ('delta.enableTypeWidening' = 'false')")
    featuresOf(target) should not contain "typeWidening"
    val off = versionOf(target.uri)
    val refused =
      refusal(write(target, batch(orders, 3), typed("3", "9000000000", "BIGINT"), Widen))
    refused.getMessage should include("has type widening set off")
    versionOf(target.uri) shouldBe off
    read(target).schema("v").dataType shouldBe IntegerType

    // Without the property, the next widening turns the feature on again, as for a table that
    // never widened: taking the feature off is not enough to keep a source that widens from it.
    alter("UNSET TBLPROPERTIES ('delta.enableTypeWidening')")
    write(target, batch(orders, 3), typed("3", "9000000000", "BIGINT"), Widen) shouldBe a[Written]
    typeWideningOf(target) shouldBe Some("true")
    featuresOf(target) should contain("typeWidening")
    read(target).schema("v").dataType shouldBe LongType
  }

  test("a run whose epoch another replaced turns no type widening on, and writes nothing") {
    val target = table("bronze/shop/widened-out-of-turn")
    val conf = spark.sessionState.newHadoopConf()
    val key = s"widened-out-of-turn.${UUID.randomUUID()}/bronze"
    val lost = WriterEpoch(key, 1L)
    val first = batch(orders, 1)
    WriterEpochs.announce(conf, lost, first.run.uuid).epoch shouldBe 1L
    val zombie = new BronzeWriter(lake, delta, CommitContext.forRun(first.run.uuid, lost))
    zombie.write(
      target,
      first,
      typed("1", "7", "SMALLINT"),
      Widen,
      Map.empty,
      Vector.empty
    ) shouldBe
      a[Written]

    // Another run takes the work over. The run that lost its turn does not know it yet, and its
    // next batch would widen: the commit that would turn the feature on is refused.
    WriterEpochs.announce(conf, WriterEpoch(key, 2L), UUID.randomUUID()).epoch shouldBe 2L
    val failure = intercept[Throwable](
      zombie.write(
        target,
        batch(orders, 2, first.run),
        typed("2", "70000", "INT"),
        Widen,
        Map.empty,
        Vector.empty
      )
    )
    causesOf(failure).collectFirst { case e: EpochNotInForceException => e.epoch } shouldBe
      Some(lost)
    typeWideningOf(target) shouldBe None
    versionOf(target.uri) shouldBe 0
    read(target).schema("v").dataType shouldBe ShortType
  }

  // ---------------------------------------------------------------------------------------------
  // Under rescue (ADR-0025 §2)
  // ---------------------------------------------------------------------------------------------

  private val Rescue = policy(onNewColumn = OnNewColumn.Rescue)

  /** Rows as a read of text gives them: with their file, and `_rescued_data` with nothing in it. */
  private def asRead(rows: DataFrame): DataFrame =
    rows.select(
      col("*"),
      lit("landing/returns/a.csv").as("_source_file"),
      lit(null).cast(StringType).as("_rescued_data")
    )

  /** What a table has in `_rescued_data`, by the `id` of each row. */
  private def rescuedIn(target: TableLocation): Seq[(String, String)] =
    read(target)
      .select(col("id").cast(StringType), col("_rescued_data"))
      .orderBy("id")
      .collect()
      .map(row => row.getString(0) -> row.getString(1))
      .toSeq

  /**
   * `_rescued_data` as a strict reader of JSON takes it (RFC 8259): one object, with no name twice,
   * no number that is no number, and nothing after it.
   */
  private def strictly(text: String): JsonNode = {
    val node = withClue(text)(StrictJson.readTree(text))
    withClue(text)(node.isObject shouldBe true)
    node
  }

  test("the reader of JSON of these tests is strict: it takes no NaN, nor a name twice") {
    Seq("""{"v":NaN}""", """{"v":Infinity}""", """{"v":1,"v":2}""", """{"v":1} {}""", "{'v':1}")
      .foreach { text =>
        withClue(text)(a[JsonProcessingException] should be thrownBy StrictJson.readTree(text))
      }
  }

  test("under rescue, a new column of text goes to _rescued_data, and its table is not changed") {
    val target = table("bronze/shop/rescued-text")
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), asRead(rows("1" -> "10")), Rescue)

    val more = asRead(
      Seq(("2", "20", "late"), ("3", "30", null), ("4", "40", """{"a": [1, "ñ"]}"""))
        .toDF("id", "amount", "note")
    )
    val rescued = SchemaChange.Unchanged.copy(rescued = Vector("note"))
    write(target, batch(returns, 2), more, Rescue) shouldBe
      Written(1, conflicts = 0, rows = Some(3), change = rescued)

    read(target).columns.toSeq shouldBe
      Seq(
        "id",
        "amount",
        "_source_file",
        "_rescued_data",
        "_run_id",
        "_batch_seq",
        "_ingested_at",
        "_source_id"
      )
    // A value of text as a text; a value of JSON kept as the text that it was written as, which
    // is what its column would have had; and nothing for a row with nothing to rescue.
    rescuedIn(target) shouldBe Seq(
      "1" -> null,
      "2" -> """{"note":"late"}""",
      "3" -> null,
      "4" -> """{"note":"{\"a\": [1, \"ñ\"]}"}"""
    )
    strictly(rescuedIn(target)(3)._2).get("note").asText() shouldBe """{"a": [1, "ñ"]}"""
    changedTheMetadata(target, 1) shouldBe false
    says(target, 1) should include(""""rescued":["note"],"missing":[],"rescued_data_added":false""")
  }

  test("under rescue, a table of types is given _rescued_data, with values that JSON takes") {
    val target = table("bronze/shop/rescued-types")
    write(target, batch(orders, 1), spark.sql("SELECT 1 AS id"), Rescue)

    val values = spark.sql(
      """SELECT 2 AS id,
        |  CAST(7 AS INT) AS i,
        |  CAST(9007199254740993 AS BIGINT) AS l,
        |  CAST('12345678901234567890.123456789012345678' AS DECIMAL(38,18)) AS d,
        |  CAST(1.5 AS DOUBLE) AS dbl,
        |  CAST('NaN' AS DOUBLE) AS nan,
        |  CAST('Infinity' AS DOUBLE) AS inf,
        |  CAST('-Infinity' AS FLOAT) AS ninf,
        |  true AS b,
        |  TIMESTAMP'2026-11-18 10:15:30.123456Z' AS ts,
        |  TIMESTAMP_NTZ'2026-11-18 10:15:30.123456' AS ntz,
        |  DATE'2026-11-18' AS dt,
        |  X'CAFE' AS bin,
        |  named_struct('a', 1, 'b', CAST(NULL AS STRING)) AS st,
        |  array(1, NULL, 3) AS arr,
        |  map('k', 1.25) AS m,
        |  'ñandú "q"' AS txt""".stripMargin
    )
    val names = values.columns.toVector.tail
    val nothing = (id: Int, but: Map[String, SparkColumn]) =>
      values.select(
        lit(id).as("id") +: names.map(n =>
          but.getOrElse(n, lit(null)).cast(values.schema(n).dataType).as(n)
        ): _*
      )
    val more = values.unionByName(nothing(3, Map.empty)).unionByName(nothing(4, Map("i" -> lit(8))))

    // In another time zone, the session says nothing of how a time is written.
    val zone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
    val written =
      try write(target, batch(orders, 2), more, Rescue)
      finally spark.conf.set("spark.sql.session.timeZone", zone)
    val rescued = SchemaChange.Unchanged.copy(rescued = names, rescuedData = true)
    written shouldBe Written(1, conflicts = 0, rows = Some(3), change = rescued)

    // Given to the table as the column of the engine that it is, at its end, in the commit of
    // the rows, which says it.
    read(target).columns.toSeq shouldBe
      Seq("id", "_run_id", "_batch_seq", "_ingested_at", "_source_id", "_rescued_data")
    read(target).schema("_rescued_data").dataType shouldBe StringType
    changedTheMetadata(target, 1) shouldBe true
    says(target, 1) should include(""""rescued_data_added":true""")

    // Each value as the JSON of Spark has it, a time to the microsecond and in UTC; a value with
    // nothing in it left out, inside a struct too; a row with nothing to rescue has nothing.
    val all = rescuedIn(target).toMap
    all("2") shouldBe
      """{"i":7,"l":9007199254740993,"d":12345678901234567890.123456789012345678,"dbl":1.5,""" +
      """"nan":"NaN","inf":"Infinity","ninf":"-Infinity","b":true,""" +
      """"ts":"2026-11-18T10:15:30.123456Z","ntz":"2026-11-18T10:15:30.123456",""" +
      """"dt":"2026-11-18","bin":"yv4=","st":{"a":1},"arr":[1,null,3],"m":{"k":1.25},""" +
      """"txt":"ñandú \"q\""}"""
    all("1") shouldBe null
    all("3") shouldBe null
    all("4") shouldBe """{"i":8}"""

    // Read strictly: a number that is no number is a text, and a decimal is exact.
    val node = strictly(all("2"))
    node.fieldNames().asScala.toSeq shouldBe names
    Seq("nan" -> "NaN", "inf" -> "Infinity", "ninf" -> "-Infinity").foreach { case (n, text) =>
      withClue(n)(node.get(n).isTextual shouldBe true)
      node.get(n).asText() shouldBe text
    }
    node.get("d").decimalValue() shouldBe
      new java.math.BigDecimal("12345678901234567890.123456789012345678")
    node.get("l").longValue() shouldBe 9007199254740993L
    strictly(all("4"))

    // A table that has _rescued_data is given nothing more, and its metadata is not changed.
    write(target, batch(orders, 3), spark.sql("SELECT 5 AS id, 'x' AS txt"), Rescue) shouldBe
      Written(
        2,
        conflicts = 0,
        rows = Some(1),
        change = SchemaChange.Unchanged.copy(rescued = Vector("txt"))
      )
    changedTheMetadata(target, 2) shouldBe false
    rescuedIn(target).toMap.apply("5") shouldBe """{"txt":"x"}"""
  }

  test(
    "the name of a column rescued is a field as it is: a dot, a quote, a grave accent, a rename"
  ) {
    val target = table("bronze/shop/rescued-names")
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), Seq("1").toDF("id"), Rescue)

    val names = Seq("a.b", "it's", "t`ick", "a\"b", "a\\b", "tel")
    val renamed = policy(onNewColumn = OnNewColumn.Rescue, renames = Map("tel" -> "phone"))
    val more = Seq(("2", "x", "y", "z", "w", "v", "555")).toDF("id" +: names: _*)
    write(target, batch(returns, 2), more, renamed) shouldBe a[Written]

    val text = rescuedIn(target).toMap.apply("2")
    text shouldBe """{"a.b":"x","it's":"y","t`ick":"z","a\"b":"w","a\\b":"v","phone":"555"}"""
    strictly(text).fieldNames().asScala.toSeq shouldBe
      Seq("a.b", "it's", "t`ick", "a\"b", "a\\b", "phone")
  }

  test("under rescue, a column of personal data is refused, by its name and not its values") {
    val target = table("bronze/shop/rescued-personal")
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), asRead(rows("1" -> "10")), Rescue)

    val declared = Map("email" -> ColumnSpec(Some("email"), Some(ColumnSpec.Mask.Hmac)))
    val more = asRead(Seq(("2", "20", "ann@example.com")).toDF("id", "amount", "email"))
    val refused = refusal(write(target, batch(returns, 2), more, Rescue, declared))
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("columns.email says that it holds personal data")
    refused.getMessage should include("schema.on_new_column: add")
    refused.getMessage should include("schema.renames")
    refused.getMessage should not include "ann@example.com"
    versionOf(target.uri) shouldBe 0

    // Added, the column is one that a mask of Silver reaches by its name.
    write(target, batch(returns, 2), more, policy(), declared) shouldBe a[Written]
    read(target).select("email").where(col("id") === "2").head().getString(0) shouldBe
      "ann@example.com"
    rescuedIn(target) shouldBe Seq("1" -> null, "2" -> null)
  }

  test("the parts of a read are what the decision compares, and a refusal names the file") {
    val target = table("bronze/shop/by-parts")
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), rows("1" -> "10"))

    // Two files of JSON: one with the column of the table under another case, and one with a
    // column that the table does not have. The read gives the column once, under its first
    // spelling; the table keeps its own, and the new one is refused under fail, by its file.
    def sparse(file: String, names: String*): Part =
      Part.Sparse(s"the file $file", StructType(names.map(StructField(_, StringType))))
    val rowsRead =
      Seq(("2", "20", null: String), ("3", null: String, "late")).toDF("id", "AMOUNT", "note")
    val parts = Vector(sparse("a.json", "id", "AMOUNT"), sparse("b.json", "id", "note"))
    val refused =
      refusal(write(target, batch(returns, 2), rowsRead, policy(OnNewColumn.Fail), parts = parts))
    refused.getMessage should include(
      "the column note (STRING) of the file b.json is not in the table"
    )

    // Under add, the column of the table is written under the spelling of the table.
    write(target, batch(returns, 2), rowsRead, parts = parts) shouldBe a[Written]
    read(target).columns.toSeq.filterNot(_.startsWith("_")) shouldBe Seq("id", "amount", "note")
    read(target).select("id", "amount", "note").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", "10", null), Row("2", "20", null), Row("3", null, "late"))
  }

  test("a rename gives a column of the source its name in Bronze") {
    val target = table("bronze/shop/renamed")
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), Seq("1" -> "ann").toDF("id", "customer"))

    val renamed = policy(renames = Map("cust_name" -> "customer"))
    write(target, batch(returns, 2), Seq("2" -> "bea").toDF("id", "cust_name"), renamed) shouldBe
      Written(1, conflicts = 0, rows = Some(1))
    read(target).select("id", "customer").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", "ann"), Row("2", "bea"))
  }

  test("a name of a column is never read as an expression: a dot, a quote, a grave accent") {
    val target = table("bronze/shop/names")
    val session = spark
    import session.implicits._
    val names = Seq("a.b", "it's", "t`ick", "a\"b")
    val first = Seq(("1", "x", "y", "z", "w")).toDF("id" +: names: _*)
    write(target, batch(returns, 1), first)
    val second = Seq(("2", "x2", "y2", "z2", "w2")).toDF("id" +: names: _*)
    write(target, batch(returns, 2), second) shouldBe Written(1, conflicts = 0, rows = Some(1))

    read(target).columns.toSeq.take(5) shouldBe "id" +: names
    read(target).orderBy("id").collect().map(row => (0 to 4).map(row.getString)).toSeq shouldBe
      Seq(Seq("1", "x", "y", "z", "w"), Seq("2", "x2", "y2", "z2", "w2"))
  }

  test("a write that Delta refuses for a feature that its table does not have is permanent") {
    val target = table("bronze/shop/feature")
    val first = batch(orders, 1)
    val appends = new BatchWrite(lake, delta, CommitContext.forRun(first.run.uuid))
    appends.append(
      target,
      BatchWrite.Batch(first.run, orders, first.id),
      spark.sql("SELECT DATE'2026-11-28' AS day"),
      Map("delta.enableTypeWidening" -> "true")
    )

    // A date to a timestamp without a zone, which the policy never asks for (ADR-0025 §3), and
    // which Delta refuses where the table does not have the feature of that type (P9.1).
    val widened = SchemaChange.Unchanged.copy(
      widened = Vector(SchemaChange.Widening("day", DateType, TimestampNTZType))
    )
    val refused = refusal(
      appends.appendShaped(
        target,
        BatchWrite.Batch(first.run, orders, batch(orders, 2, first.run).id),
        Map.empty
      )(_ =>
        BatchWrite.Shaped(
          spark.sql("SELECT TIMESTAMP_NTZ'2026-11-28 10:00:00' AS day"),
          widened
        )
      )
    )
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("does not have a feature of Delta")
    versionOf(target.uri) shouldBe 0
  }

  // ---------------------------------------------------------------------------------------------
  // Another writer, while a batch is written
  // ---------------------------------------------------------------------------------------------

  /**
   * Writes `held` up to the point where its rows are computed, which is after Delta has looked
   * at the table for it, lets `meanwhile` run whole, and then lets the first go on to its
   * commit.
   */
  private def whileWriting(
      target: TableLocation,
      held: BronzeBatch,
      heldRows: DataFrame,
      policy: SchemaPolicy = SchemaPolicy.Default,
      keeps: Seq[String] = Nil
  )(
      meanwhile: => Any
  ): Either[Throwable, BatchWrite.Result] = {
    val gate = Gate.close()
    val thread = Executors.newSingleThreadExecutor()
    try {
      val writing = Future(
        new BronzeWriter(lake, delta, CommitContext.forRun(held.run.uuid), statistics = keeps)
          .write(
            target,
            held,
            heldRows.withColumn("id", Gate.passing(col("id"))),
            policy,
            Map.empty,
            Vector.empty
          )
      )(
        ExecutionContext.fromExecutor(thread)
      )
      gate.awaitArrival()
      try meanwhile
      finally gate.open()
      Await.ready(writing, 2.minutes).value.value.toEither
    } finally {
      gate.open()
      thread.shutdownNow(): Unit
    }
  }

  test("two sources that make one table at the same moment are both in it") {
    val target = table("bronze/shop/made-twice")

    val loser = whileWriting(target, batch(orders, 1), rows("o1" -> "1")) {
      write(target, batch(returns, 1), rows("r1" -> "1")) shouldBe Written(
        0,
        conflicts = 0,
        rows = Some(1)
      )
    }

    // The one that lost the making of the table wrote again, on the table that was there.
    loser.value shouldBe Written(1, conflicts = 1, rows = Some(1))
    idsOf(target) shouldBe Seq("o1", "r1")
    (0L to 1L).map(entry(target.uri, _).complete) shouldBe Seq(true, true)
  }

  test("a batch that another writer of its sequence commits first is there, and is there once") {
    val target = table("bronze/shop/zombie")
    write(target, batch(returns, 1), rows("1" -> "10")) shouldBe Written(
      0,
      conflicts = 0,
      rows = Some(1)
    )

    // Two runs with batch 2: one that lost its lease and went on, and the one that took it.
    val late = whileWriting(target, batch(returns, 2), rows("2" -> "20")) {
      write(target, batch(returns, 2), rows("2" -> "20")) shouldBe Written(
        1,
        conflicts = 0,
        rows = Some(1)
      )
    }

    late.value shouldBe AlreadyThere(Some(1))
    idsOf(target) shouldBe Seq("1", "2")
    versionOf(target.uri) shouldBe 1
  }

  test("two runs that make a table with the same batch leave it there once") {
    val target = table("bronze/shop/zombie-at-the-start")

    val late = whileWriting(target, batch(returns, 1), rows("1" -> "10")) {
      write(target, batch(returns, 1), rows("1" -> "10")) shouldBe Written(
        0,
        conflicts = 0,
        rows = Some(1)
      )
    }

    late.value shouldBe AlreadyThere(Some(0))
    idsOf(target) shouldBe Seq("1")
    versionOf(target.uri) shouldBe 0
  }

  test("a sequence that another writer moves under a batch, without writing it, fails for good") {
    val target = table("bronze/shop/two-writers")
    write(target, batch(returns, 1), rows("1" -> "10")) shouldBe Written(
      0,
      conflicts = 0,
      rows = Some(1)
    )

    // Batch 3 is being written when batch 2 of the same sequence is committed: two writers of
    // one sequence, which is what a lease is there to prevent.
    val failed = whileWriting(target, batch(returns, 3), rows("3" -> "30")) {
      write(target, batch(returns, 2), rows("2" -> "20")) shouldBe Written(
        1,
        conflicts = 0,
        rows = Some(1)
      )
    }

    val refused = failed.left.value
    refused shouldBe a[RunFailedException]
    refused.asInstanceOf[RunFailedException].failure shouldBe FailureClass.Permanent
    refused.getMessage should include("two writers of one sequence")
    idsOf(target) shouldBe Seq("1", "2")
    delta.lastVersion(target, TxnAppId.of(returns, Layer.Bronze)) shouldBe Some(2)
  }

  // ---------------------------------------------------------------------------------------------
  // Another writer that changes the schema of the table under a write (ADR-0025 §10)
  // ---------------------------------------------------------------------------------------------

  /**
   * A table of `orders` whose column `v` is an int, with type widening on, as P9.7 turns it on
   * for a source that widens.
   */
  private def ofInts(name: String): TableLocation = {
    val target = table(name)
    write(target, batch(orders, 1), typed("1", "7", "INT"))
    spark
      .sql(
        s"ALTER TABLE delta.`${target.uri}` SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
      )
      .collect(): Unit
    target
  }

  /** Another source of the table, which widens its column `v` to a long with a row of its own. */
  private def widenedByAnother(target: TableLocation): Assertion = {
    val other = batch(returns, 1)
    val widened = new BatchWrite(lake, delta, CommitContext.forRun(other.run.uuid)).appendShaped(
      target,
      BatchWrite.Batch(other.run, returns, other.id),
      Map.empty
    )(_ =>
      BatchWrite.Shaped(
        typed("r1", "9000000000", "BIGINT"),
        SchemaChange.Unchanged.copy(widened =
          Vector(SchemaChange.Widening("v", IntegerType, LongType))
        )
      )
    )
    widened shouldBe a[Written]
  }

  test("a column that another writer adds under a write is in its rows with nothing in it") {
    val target = table("bronze/shop/added-under")
    val session = spark
    import session.implicits._
    write(target, batch(orders, 1), rows("1" -> "10"))

    val held = whileWriting(target, batch(orders, 2), rows("2" -> "20")) {
      write(target, batch(returns, 1), Seq(("r1", "5", "a note")).toDF("id", "amount", "note"))
    }

    // Shaped again against the table that the other left, once: the column is one that the
    // rows lack, which the policy leaves with nothing in it.
    held.value shouldBe Written(
      2,
      conflicts = 1,
      rows = Some(1),
      change = SchemaChange.Unchanged.copy(missing = Vector("note"))
    )
    read(target).select("id", "note").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", null), Row("2", null), Row("r1", "a note"))
  }

  test("a column rescued that another writer adds under a write is written to it") {
    val target = table("bronze/shop/rescued-under")
    val session = spark
    import session.implicits._
    write(target, batch(orders, 1), rows("1" -> "10"), Rescue)

    val notes = Seq(("2", "20", "rescued at first")).toDF("id", "amount", "note")
    val held = whileWriting(target, batch(orders, 2), notes, Rescue) {
      write(target, batch(returns, 1), Seq(("r1", "5", "a note")).toDF("id", "amount", "note"))
    }

    // Shaped again against the table that the other left: the column is the table's now, and
    // nothing is rescued, nor is _rescued_data given to the table.
    held.value shouldBe Written(2, conflicts = 1, rows = Some(1))
    read(target).columns should not contain "_rescued_data"
    read(target).select("id", "note").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", null), Row("2", "rescued at first"), Row("r1", "a note"))
  }

  test("a column that another writer widens under a write takes the rows cast to its new type") {
    val target = ofInts("bronze/shop/widened-under")

    val held = whileWriting(target, batch(orders, 2), typed("2", "8", "INT")) {
      widenedByAnother(target)
    }

    // Of a type narrower than its column now: cast, and no change (ADR-0025 §2).
    held.value shouldBe Written(3, conflicts = 1, rows = Some(1))
    read(target).schema("v").dataType shouldBe LongType
    read(target).select("id", "v").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", 7L), Row("2", 8L), Row("r1", 9000000000L))
  }

  test("a change under a write that the policy of its source refuses fails it at once") {
    val target = table("bronze/shop/refused-under")
    val session = spark
    import session.implicits._
    write(target, batch(orders, 1), rows("1" -> "10"))

    val strict = policy(onMissingColumn = OnMissingColumn.Fail)
    val held = whileWriting(target, batch(orders, 2), rows("2" -> "20"), strict) {
      write(target, batch(returns, 1), Seq(("r1", "5", "a note")).toDF("id", "amount", "note"))
    }

    val refused = held.left.value
    refused shouldBe a[RunFailedException]
    refused.asInstanceOf[RunFailedException].failure shouldBe FailureClass.Permanent
    refused.getMessage should include("the column note of the table is not in the read")
    refused.getMessage should include("schema.on_missing_column: fail")
    delta.lastVersion(target, TxnAppId.of(orders, Layer.Bronze)) shouldBe Some(1)
  }

  test("a column widened by another writer after the rows were shaped is shaped for again") {
    // The other writer commits between the shape and the transaction of the write: Delta finds
    // rows of an int for a column of a long, which it refuses as an analysis and not as a
    // conflict. The table is not the one that the rows were shaped against: shaped again.
    val target = ofInts("bronze/shop/widened-between")
    val ours = batch(orders, 2)
    val against = new java.util.concurrent.ConcurrentLinkedQueue[String]
    val result = new BatchWrite(lake, delta, CommitContext.forRun(ours.run.uuid)).appendShaped(
      target,
      BatchWrite.Batch(ours.run, orders, ours.id),
      Map.empty
    ) { schema =>
      val column = schema.value("v").dataType
      against.add(column.sql)
      if (against.size == 1) widenedByAnother(target) else succeed
      BatchWrite.Shaped(typed("2", "8", column.sql))
    }

    result shouldBe Written(3, conflicts = 1, rows = Some(1))
    against.toArray.toSeq shouldBe Seq("INT", "BIGINT")
    read(target).select("id", "v").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", 7L), Row("2", 8L), Row("r1", 9000000000L))
  }

  test("rows that Delta refuses of a table that nobody changed are refused for good") {
    val target = ofInts("bronze/shop/refused-unchanged")
    val ours = batch(orders, 2)
    var shapes = 0
    val refused = refusal(
      new BatchWrite(lake, delta, CommitContext.forRun(ours.run.uuid)).appendShaped(
        target,
        BatchWrite.Batch(ours.run, orders, ours.id),
        Map.empty
      ) { _ =>
        shapes += 1
        // A long for a column of an int, with nothing said to change the table.
        BatchWrite.Shaped(typed("2", "9000000000", "BIGINT"))
      }
    )
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("does not take the rows")
    shapes shouldBe 1
  }

  // ---------------------------------------------------------------------------------------------
  // Another writer between the shape of a write and its transaction (ADR-0026)
  // ---------------------------------------------------------------------------------------------

  /**
   * Writes `held` with a writer that lets `meanwhile` run whole once the rows of its first
   * attempt are shaped, before its transaction starts: the window that Delta does not look at,
   * where the rows of the other are taken as they are if they fit the table.
   */
  private def shapedThen(
      target: TableLocation,
      held: BronzeBatch,
      heldRows: DataFrame,
      policy: SchemaPolicy = SchemaPolicy.Default,
      keeps: Seq[String] = Nil
  )(meanwhile: => Any): Either[Throwable, BatchWrite.Result] = {
    var shapes = 0
    val writer = new BronzeWriter(
      lake,
      delta,
      CommitContext.forRun(held.run.uuid),
      afterShape = () => {
        shapes += 1
        if (shapes == 1) meanwhile: Unit
      },
      statistics = keeps
    )
    scala.util.Try(writer.write(target, held, heldRows, policy, Map.empty, Vector.empty)).toEither
  }

  /** Another source of the table, whose rows have a column `note` that the table does not. */
  private def notedByAnother(target: TableLocation): BatchWrite.Result = {
    val session = spark
    import session.implicits._
    write(target, batch(returns, 1), Seq(("r1", "5", "a note")).toDF("id", "amount", "note"))
  }

  test("under fail, a column that another writer adds after the shape refuses the batch") {
    val target = table("bronze/shop/added-after-shape")
    write(target, batch(orders, 1), rows("1" -> "10"))

    val strict = policy(onMissingColumn = OnMissingColumn.Fail)
    val held =
      shapedThen(target, batch(orders, 2), rows("2" -> "20"), strict)(notedByAnother(target))

    // Delta would take rows without the column; the LogStore refuses the commit for its base,
    // and the rows, shaped again, are refused by the policy.
    val refused = held.left.value
    refused shouldBe a[RunFailedException]
    refused.asInstanceOf[RunFailedException].failure shouldBe FailureClass.Permanent
    refused.getMessage should include("the column note of the table is not in the read")
    delta.lastVersion(target, TxnAppId.of(orders, Layer.Bronze)) shouldBe Some(1)
    idsOf(target) shouldBe Seq("1", "r1")
  }

  test("under null, the commit of a write says the column that another adds after its shape") {
    val target = table("bronze/shop/missing-after-shape")
    write(target, batch(orders, 1), rows("1" -> "10"))

    val second = batch(orders, 2)
    val held = shapedThen(target, second, rows("2" -> "20"))(notedByAnother(target))

    val missing = SchemaChange.Unchanged.copy(missing = Vector("note"))
    held.value shouldBe Written(2, conflicts = 1, rows = Some(1), change = missing)
    says(target, 2) shouldBe
      CommitMetadata(second.run, orders, second.id, missing, state = Some(second.state)).text
    // The commit names the version that its rows were shaped against the second time.
    entry(target.uri, 2).basedOn shouldBe Some(1L)
  }

  test("a column that another writer adds after the shape, which the write rescued, is written") {
    val target = table("bronze/shop/rescued-after-shape")
    val session = spark
    import session.implicits._
    write(target, batch(orders, 1), rows("1" -> "10"), Rescue)

    val notes = Seq(("2", "20", "rescued at first")).toDF("id", "amount", "note")
    val held = shapedThen(target, batch(orders, 2), notes, Rescue)(notedByAnother(target))

    held.value shouldBe Written(2, conflicts = 1, rows = Some(1))
    read(target).columns should not contain "_rescued_data"
    read(target).select("id", "note").orderBy("id").collect().toSeq shouldBe
      Seq(Row("1", null), Row("2", "rescued at first"), Row("r1", "a note"))
  }

  test("of two writers that add one column with two types, Delta widens nothing by itself") {
    // The table widens types, and the policy of the source does not (on_type_change: fail).
    val target = table("bronze/shop/added-twice")
    write(target, batch(orders, 1), rows("1" -> "10"))
    spark
      .sql(
        s"ALTER TABLE delta.`${target.uri}` SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')"
      )
      .collect(): Unit

    val ours = spark.sql("SELECT '2' AS id, '20' AS amount, CAST(5000000000 AS BIGINT) AS w")
    val held = shapedThen(target, batch(orders, 2), ours) {
      write(target, batch(returns, 1), spark.sql("SELECT 'r1' AS id, '5' AS amount, 5 AS w"))
    }

    // Shaped against the table without `w`, the rows would add it as a long, and Delta, finding
    // it an int, would widen it with mergeSchema. Shaped again, they widen a column that the
    // other added, which the policy refuses.
    val refused = held.left.value
    refused shouldBe a[RunFailedException]
    refused.asInstanceOf[RunFailedException].failure shouldBe FailureClass.Permanent
    read(target).schema("w").dataType shouldBe IntegerType
    delta.lastVersion(target, TxnAppId.of(orders, Layer.Bronze)) shouldBe Some(1)
  }

  test("an append of another writer after the shape changes nothing of a write") {
    val target = table("bronze/shop/appended-after-shape")
    write(target, batch(orders, 1), rows("1" -> "10"))

    val held = shapedThen(target, batch(orders, 2), rows("2" -> "20")) {
      write(target, batch(returns, 1), rows("r1" -> "5"))
    }

    // The other's commit has no line of a change: the commit after it is taken at once.
    held.value shouldBe Written(2, conflicts = 0, rows = Some(1))
    entry(target.uri, 1).changesMetadata shouldBe Some(false)
    entry(target.uri, 2).basedOn shouldBe Some(0L)
  }

  test("type widening that an operator sets off after the shape is not set on by the write") {
    val target = table("bronze/shop/off-after-shape")
    write(target, batch(orders, 1), typed("1", "7", "SMALLINT"), Widen)

    val held = shapedThen(target, batch(orders, 2), typed("2", "70000", "INT"), Widen) {
      spark
        .sql(
          s"ALTER TABLE delta.`${target.uri}` " +
            "SET TBLPROPERTIES ('delta.enableTypeWidening' = 'false')"
        )
        .collect(): Unit
    }

    // The write was to turn it on, against the table as it was: the LogStore refuses that
    // commit, and the table as it is now has it set off, which the engine does not undo.
    val refused = held.left.value
    refused shouldBe a[RunFailedException]
    refused.getMessage should include("has type widening set off")
    typeWideningOf(target) shouldBe Some("false")
    read(target).schema("v").dataType shouldBe ShortType
  }

  // ---------------------------------------------------------------------------------------------
  // The columns that a table keeps statistics of (ADR-0035)
  // ---------------------------------------------------------------------------------------------

  /** What a source wants statistics of: the columns of the engine, and these of its own. */
  private def wanting(columns: String*): Seq[String] = StatisticsColumns.OfTheEngine ++ columns

  private def keeping(
      target: TableLocation,
      batch: BronzeBatch,
      rows: DataFrame,
      columns: Seq[String]
  ): BatchWrite.Result =
    new BronzeWriter(lake, delta, CommitContext.forRun(batch.run.uuid), statistics = columns)
      .write(target, batch, rows, policy(), Map.empty, Vector.empty)

  /** The columns that a table says it keeps statistics of, as it says them. */
  private def saidBy(target: TableLocation): Option[Seq[String]] =
    TableShape.statisticsIn(DeltaLog.forTable(spark, target.uri).update().metadata.configuration)

  /** The columns of the engine that a table of these tests has, as a table is told them. */
  private def ofTheEngineIn(target: TableLocation): Seq[String] =
    StatisticsColumns.OfTheEngine.filter(read(target).columns.contains).map(name => s"`$name`")

  /** The columns whose least value the files that a commit added say. */
  private def keptAt(target: TableLocation, version: Long): Set[String] =
    DeltaLog
      .forTable(spark, target.uri)
      .getChanges(version)
      .next()
      ._2
      .collect { case added: AddFile => added.stats }
      .flatMap(stats => strictly(stats).path("minValues").fieldNames().asScala)
      .toSet

  private def noted(id: String, amount: String, note: String): DataFrame = {
    val session = spark
    import session.implicits._
    Seq((id, amount, note)).toDF("id", "amount", "note")
  }

  test("a table that a batch makes says the columns that it keeps statistics of, and no other") {
    val target = table("bronze/shop/statistics-made")

    // What the source wants and the rows have, under the name that the rows have it by: in the
    // commit that makes the table, and no other.
    keeping(target, batch(orders, 1), rows("1" -> "10"), wanting("ID", "later")) shouldBe
      Written(0, conflicts = 0, rows = Some(1))
    ofTheEngineIn(target) should contain allOf ("`_run_id`", "`_batch_seq`", "`_source_id`")
    saidBy(target).value shouldBe ofTheEngineIn(target) :+ "`id`"
    keptAt(target, 0) should (contain("id") and contain("_source_id") and not contain "amount")

    // A batch after it finds the table saying them, and changes nothing of it.
    keeping(target, batch(orders, 2), rows("2" -> "20"), wanting("ID", "later")) shouldBe
      Written(1, conflicts = 0, rows = Some(1))
    changedTheMetadata(target, 1) shouldBe false
    keptAt(target, 1) should (contain("id") and not contain "amount")
  }

  test("a column that a table takes later is said by the next write, in a commit of its own") {
    val target = table("bronze/shop/statistics-later")
    val wanted = wanting("id", "note")
    keeping(target, batch(orders, 1), rows("1" -> "10"), wanted)

    // The rows bring the column to the table: Delta refuses a table that names a column that it
    // does not have, and the file of these rows says nothing of it.
    keeping(target, batch(orders, 2), noted("2", "20", "a note"), wanted) match {
      case done: Written =>
        (done.version, done.change.added.map(_.name)) shouldBe ((1L, Seq("note")))
      case other => fail(s"the batch was not written by this write: $other")
    }
    saidBy(target).value shouldBe ofTheEngineIn(target) :+ "`id`"
    keptAt(target, 1) should not contain "note"

    // The next write says it: version 2, by the run, for the batch, with no transaction, and
    // version 3 the rows, each named against the version that it was shaped against.
    val third = batch(orders, 3)
    keeping(target, third, noted("3", "30", "another"), wanted) shouldBe
      Written(3, conflicts = 0, rows = Some(1))
    saidBy(target).value shouldBe ofTheEngineIn(target) ++ Seq("`id`", "`note`")
    changedTheMetadata(target, 2) shouldBe true
    transactionsIn(target, 2) shouldBe empty
    says(target, 2) shouldBe
      CommitMetadata(third.run, orders, third.id, tableChange = Some(TableChange.Statistics)).text
    entry(target.uri, 2).runId shouldBe Some(third.run.uuid)
    (entry(target.uri, 2).basedOn, entry(target.uri, 3).basedOn) shouldBe ((Some(1L), Some(2L)))
    delta.changesWithin(target, third.id, 0L, 2L) shouldBe Vector(2L -> TableChange.Statistics)
    keptAt(target, 3) should (contain("note") and not contain "amount")

    // Written again, nothing is done: the table has the batch.
    keeping(target, third, noted("3", "30", "another"), wanted) shouldBe AlreadyThere(Some(3L))
    idsOf(target) shouldBe Seq("1", "2", "3")
  }

  test("a table that said nothing says the columns of its source from its next write on") {
    // A table of before the engine said any: it keeps statistics of its first columns, whatever
    // they hold.
    val target = table("bronze/shop/statistics-unsaid")
    write(target, batch(orders, 1), rows("1" -> "10"))
    saidBy(target) shouldBe None
    keptAt(target, 0) should (contain("id") and contain("amount"))

    val second = batch(orders, 2)
    keeping(target, second, rows("2" -> "20"), wanting("id")) shouldBe
      Written(2, conflicts = 0, rows = Some(1))
    saidBy(target).value shouldBe ofTheEngineIn(target) :+ "`id`"
    says(target, 1) shouldBe
      CommitMetadata(second.run, orders, second.id, tableChange = Some(TableChange.Statistics)).text
    // The file of before says what it said, and those of from here on say no value of a column
    // that nobody said.
    keptAt(target, 2) should (contain("id") and not contain "amount")
    read(target).where("amount = '10'").count() shouldBe 1L

    // A writer that says no column leaves the table as it is: what is no table of a source.
    write(target, batch(orders, 3), rows("3" -> "30")) shouldBe
      Written(3, conflicts = 0, rows = Some(1))
    saidBy(target).value shouldBe ofTheEngineIn(target) :+ "`id`"
  }

  test("what a table said stays: a source adds its columns, and says none that is said") {
    val target = table("bronze/shop/statistics-shared")
    keeping(target, batch(orders, 1), rows("o1" -> "1"), wanting("id"))
    // An operator adds a column, written with no grave accents and in another case.
    val operators = (saidBy(target).value :+ "AMOUNT").mkString(",")
    spark
      .sql(
        s"ALTER TABLE delta.`${target.uri}` SET TBLPROPERTIES " +
          s"('${TableShape.StatisticsProperty}' = '$operators')"
      )
      .collect()

    // Another source of the table wants what is said already, by the first and by the operator.
    keeping(target, batch(returns, 1), rows("r1" -> "5"), wanting("amount", "Id")) shouldBe
      Written(2, conflicts = 0, rows = Some(1))
    saidBy(target).value.mkString(",") shouldBe operators
    changedTheMetadata(target, 2) shouldBe false
  }

  test("a column of a type that keeps no statistics, or that the rows lack, is not said") {
    val target = table("bronze/shop/statistics-typed")
    val typed = rows("1" -> "10")
      .withColumn("flag", lit(true))
      .withColumn("bytes", lit(Array[Byte](1, 2)))
      .withColumn("with.dot", lit("a"))
    keeping(target, batch(orders, 1), typed, wanting("flag", "bytes", "with.dot", "gone"))
    // And a name with a dot is said as a name, not as a field within a column.
    saidBy(target).value shouldBe ofTheEngineIn(target) :+ "`with.dot`"
    keptAt(target, 0) should contain("with.dot")
    keptAt(target, 0) should contain noneOf ("flag", "bytes", "id", "amount")

    // And so a table that is there is told, in a text of SQL, whatever the name has in it.
    val odd = Seq("it's", "back\\slash", "t`ick", "Ünï côde".replace(' ', '-'))
    val named = odd.foldLeft(typed)((rows, name) => rows.withColumn(name, lit("x")))
    val another = table("bronze/shop/statistics-named")
    write(another, batch(orders, 1), named)
    // Whatever the session says of how a text of SQL is read, which a profile may set: it is
    // left as it was.
    val textsAsWritten = "spark.sql.parser.escapedStringLiterals"
    spark.conf.set(textsAsWritten, "true")
    try {
      keeping(another, batch(orders, 2), named, wanting(odd: _*)) shouldBe
        Written(2, conflicts = 0, rows = Some(1))
      spark.conf.get(textsAsWritten) shouldBe "true"
    } finally spark.conf.unset(textsAsWritten)
    saidBy(another).value.flatMap(TableShape.statisticsPath) shouldBe
      ofTheEngineIn(another).flatMap(TableShape.statisticsPath) ++ odd
    keptAt(another, 2) should contain allElementsOf odd
  }

  test("two sources that make one table at the same moment leave it saying the columns of both") {
    val target = table("bronze/shop/statistics-made-twice")

    val loser =
      whileWriting(target, batch(orders, 1), rows("o1" -> "1"), keeps = wanting("id")) {
        keeping(target, batch(returns, 1), rows("r1" -> "1"), wanting("amount")) shouldBe
          Written(0, conflicts = 0, rows = Some(1))
      }

    // The one that lost the making of the table found it saying the columns of the other: it
    // said its own in a commit, and wrote its rows.
    loser.value shouldBe Written(2, conflicts = 1, rows = Some(1))
    saidBy(target).value shouldBe ofTheEngineIn(target) ++ Seq("`amount`", "`id`")
    idsOf(target) shouldBe Seq("o1", "r1")
    (0L to 2L).map(entry(target.uri, _).complete) shouldBe Seq(true, true, true)
  }

  test("columns that another writer says after the shape are looked at again, and said once") {
    val target = table("bronze/shop/statistics-after-shape")
    keeping(target, batch(orders, 1), rows("o1" -> "1"), wanting("id"))

    // Another source says `amount` after these rows were shaped against version 0: the commit
    // that would say it again names a base that the table has changed since, and is refused.
    val held = shapedThen(target, batch(returns, 1), rows("r1" -> "5"), keeps = wanting("amount")) {
      keeping(target, batch(orders, 2), rows("o2" -> "2"), wanting("id", "amount")) shouldBe
        Written(2, conflicts = 0, rows = Some(1))
    }

    held.value shouldBe Written(3, conflicts = 1, rows = Some(1))
    saidBy(target).value shouldBe ofTheEngineIn(target) ++ Seq("`id`", "`amount`")
    (1L to 3L).map(changedTheMetadata(target, _)) shouldBe Seq(true, false, false)
    idsOf(target) shouldBe Seq("o1", "o2", "r1")
  }

  test("a commit after the shape that says nothing of what it changed refuses the write once") {
    // As an entry made before migration V6 says nothing: the first write that names a base
    // before it is refused, shaped again, and written.
    val target = table("bronze/shop/unmarked-after-shape")
    write(target, batch(orders, 1), rows("1" -> "10"))

    val held = shapedThen(target, batch(orders, 2), rows("2" -> "20")) {
      write(target, batch(returns, 1), rows("r1" -> "5"))
      forgetWhatItChanged(target.uri, 1L)
    }

    held.value shouldBe Written(2, conflicts = 1, rows = Some(1))
    entry(target.uri, 2).basedOn shouldBe Some(1L)
    idsOf(target) shouldBe Seq("1", "2", "r1")
  }

  // ---------------------------------------------------------------------------------------------
  // The columns that a read gives a row, in a table that does not have them
  // ---------------------------------------------------------------------------------------------

  private val refunds = SourceId.parse("shop.refunds").value

  /** The columns that a table has after those of its first source and of the writer. */
  private def gainedBy(target: TableLocation): Seq[String] =
    read(target).columns.toSeq.dropWhile(_ != "_source_id").drop(1)

  private def filesIn(target: TableLocation): Seq[Row] =
    read(target).select("id", "_source_file", "_rescued_data").orderBy("id").collect().toSeq

  test("a table that a source with no file made takes the rows of a source of files") {
    // A table of two sources, one of a database and one of files (ADR-0008): the first has no
    // file to say. The columns that a read gives a row are the engine's, and the table gains
    // them whatever the policy of the source says of a new column, which they are not.
    val target = table("bronze/shop/of-a-table-then-of-files")
    val strict = policy(onNewColumn = OnNewColumn.Fail, onMissingColumn = OnMissingColumn.Fail)
    write(target, batch(orders, 1), rows("1" -> "10")) shouldBe
      Written(0, conflicts = 0, rows = Some(1))
    gainedBy(target) shouldBe empty

    val gained = SchemaChange.Unchanged.copy(ofTheRead = Vector("_source_file", "_rescued_data"))
    write(target, batch(returns, 1), asRead(rows("2" -> "20")), strict) shouldBe
      Written(1, conflicts = 0, rows = Some(1), change = gained)

    // At the end of the table, in the commit of the rows, which says them; and the rows of
    // the source with no file have nothing in them.
    gainedBy(target) shouldBe Seq("_source_file", "_rescued_data")
    changedTheMetadata(target, 1) shouldBe true
    says(target, 1) should include(""""of_the_read":["_source_file","_rescued_data"]""")
    filesIn(target) shouldBe Seq(Row("1", null, null), Row("2", "landing/returns/a.csv", null))

    // Said once: the batches after it change nothing, of either source.
    write(target, batch(returns, 2), asRead(rows("3" -> "30")), strict) shouldBe
      Written(2, conflicts = 0, rows = Some(1))
    write(target, batch(orders, 2), rows("4" -> "40"), strict) shouldBe
      Written(3, conflicts = 0, rows = Some(1))
    (2L to 3L).map(changedTheMetadata(target, _)) shouldBe Seq(false, false)
    says(target, 2) should not include "schema"
    filesIn(target).map(_.get(1)) shouldBe
      Seq(null, "landing/returns/a.csv", "landing/returns/a.csv", null)
  }

  test("a table that a source with no file made gains the file of a row, its size and its time") {
    val target = table("bronze/shop/of-a-table-then-of-its-files")
    val session = spark
    import session.implicits._
    val at = Timestamp.from(Instant.parse("2026-12-30T08:00:00.123Z"))
    write(target, batch(orders, 1), rows("1" -> "10")) shouldBe
      Written(0, conflicts = 0, rows = Some(1))

    val ofAFile = Seq(("2", "20", "landing/returns/a.csv", 5L, at, None: Option[String]))
      .toDF(
        "id",
        "amount",
        "_source_file",
        "_source_file_size",
        "_source_file_modified_at",
        "_rescued_data"
      )
    val ofARead =
      Seq("_source_file", "_source_file_size", "_source_file_modified_at", "_rescued_data")
    write(target, batch(returns, 1), ofAFile, policy(onNewColumn = OnNewColumn.Fail)) shouldBe
      Written(
        1,
        conflicts = 0,
        rows = Some(1),
        change = SchemaChange.Unchanged.copy(ofTheRead = ofARead.toVector)
      )

    gainedBy(target) shouldBe ofARead
    read(target)
      .select("id", "_source_file", "_source_file_size", "_source_file_modified_at")
      .orderBy("id")
      .collect()
      .toSeq shouldBe Seq(
      Row("1", null, null, null),
      Row("2", "landing/returns/a.csv", 5L, at)
    )
  }

  test("a table that a source of files made takes the rows of a source with no file") {
    val target = table("bronze/shop/of-files-then-of-a-table")
    val strict = policy(onNewColumn = OnNewColumn.Fail, onMissingColumn = OnMissingColumn.Fail)
    write(target, batch(returns, 1), asRead(rows("1" -> "10")), strict) shouldBe
      Written(0, conflicts = 0, rows = Some(1))

    // The columns of a read are not the source's to lack: nothing is missing, and nothing said.
    write(target, batch(orders, 1), rows("2" -> "20"), strict) shouldBe
      Written(1, conflicts = 0, rows = Some(1))
    changedTheMetadata(target, 1) shouldBe false
    says(target, 1) should not include "schema"
    filesIn(target) shouldBe Seq(Row("1", "landing/returns/a.csv", null), Row("2", null, null))
  }

  test("a table of types takes the rows of a read of text, with _rescued_data, said once") {
    // A table that a read of types made has the file of a row, and no `_rescued_data`
    // (ADR-0025): a read of text gives the column, with nothing in it.
    val target = table("bronze/shop/of-types-then-of-text")
    val session = spark
    import session.implicits._
    val ofTypes = rows("1" -> "10").withColumn("_source_file", lit("landing/orders/a.parquet"))
    write(target, batch(orders, 1), ofTypes) shouldBe Written(0, conflicts = 0, rows = Some(1))
    gainedBy(target) shouldBe empty

    write(target, batch(returns, 1), asRead(rows("2" -> "20"))) shouldBe Written(
      1,
      conflicts = 0,
      rows = Some(1),
      change = SchemaChange.Unchanged.copy(ofTheRead = Vector("_rescued_data"))
    )
    gainedBy(target) shouldBe Seq("_rescued_data")
    says(target, 1) should include(""""of_the_read":["_rescued_data"]""")
    says(target, 1) should include(""""rescued_data_added":false""")

    // A value rescued after it goes to the column that the table has by now.
    val more = asRead(Seq(("3", "30", "late")).toDF("id", "amount", "note"))
    write(target, batch(returns, 2), more, Rescue) shouldBe Written(
      2,
      conflicts = 0,
      rows = Some(1),
      change = SchemaChange.Unchanged.copy(rescued = Vector("note"))
    )
    rescuedIn(target) shouldBe Seq("1" -> null, "2" -> null, "3" -> """{"note":"late"}""")
  }

  test("a table gains _rescued_data once, by the rescue that adds it, with the file of its rows") {
    // The rescue says the column that it adds as it always did, and the file beside it.
    val target = table("bronze/shop/of-a-table-then-rescued")
    val session = spark
    import session.implicits._
    write(target, batch(orders, 1), rows("1" -> "10"))

    val more = asRead(Seq(("2", "20", "late")).toDF("id", "amount", "note"))
    write(target, batch(returns, 1), more, Rescue) shouldBe Written(
      1,
      conflicts = 0,
      rows = Some(1),
      change = SchemaChange.Unchanged.copy(
        rescued = Vector("note"),
        rescuedData = true,
        ofTheRead = Vector("_source_file")
      )
    )
    gainedBy(target) shouldBe Seq("_source_file", "_rescued_data")
    rescuedIn(target) shouldBe Seq("1" -> null, "2" -> """{"note":"late"}""")
  }

  test("two sources of files that write at once a table without their columns are both in it") {
    // The one that commits second finds the columns in the table: its rows are shaped again,
    // and its commit says nothing.
    val gained = SchemaChange.Unchanged.copy(ofTheRead = Vector("_source_file", "_rescued_data"))
    val under = table("bronze/shop/gained-under-a-write")
    write(under, batch(orders, 1), rows("1" -> "10"))
    val held = whileWriting(under, batch(returns, 1), asRead(rows("r1" -> "5"))) {
      write(under, batch(refunds, 1), asRead(rows("f1" -> "7"))) shouldBe
        Written(1, conflicts = 0, rows = Some(1), change = gained)
    }
    held.value shouldBe Written(2, conflicts = 1, rows = Some(1))
    gainedBy(under) shouldBe Seq("_source_file", "_rescued_data")
    (1L to 2L).map(changedTheMetadata(under, _)) shouldBe Seq(true, false)
    filesIn(under).map(_.get(1)) shouldBe
      Seq(null, "landing/returns/a.csv", "landing/returns/a.csv")
    idsOf(under) shouldBe Seq("1", "f1", "r1")

    // And where the other commits after the rows were shaped: the commit that would add them
    // again names a base that the table has changed since.
    val after = table("bronze/shop/gained-after-the-shape")
    write(after, batch(orders, 1), rows("1" -> "10"))
    val shaped = shapedThen(after, batch(returns, 1), asRead(rows("r1" -> "5"))) {
      write(after, batch(refunds, 1), asRead(rows("f1" -> "7"))) shouldBe
        Written(1, conflicts = 0, rows = Some(1), change = gained)
    }
    shaped.value shouldBe Written(2, conflicts = 1, rows = Some(1))
    gainedBy(after) shouldBe Seq("_source_file", "_rescued_data")
    (1L to 2L).map(changedTheMetadata(after, _)) shouldBe Seq(true, false)
    idsOf(after) shouldBe Seq("1", "f1", "r1")

    // A source with no file that writes meanwhile is not held up by them.
    val beside = table("bronze/shop/gained-beside-a-table")
    write(beside, batch(orders, 1), rows("1" -> "10"))
    val ofATable = whileWriting(beside, batch(orders, 2), rows("2" -> "20")) {
      write(beside, batch(returns, 1), asRead(rows("r1" -> "5"))) shouldBe
        Written(1, conflicts = 0, rows = Some(1), change = gained)
    }
    ofATable.value shouldBe Written(2, conflicts = 1, rows = Some(1))
    filesIn(beside) shouldBe Seq(
      Row("1", null, null),
      Row("2", null, null),
      Row("r1", "landing/returns/a.csv", null)
    )
  }
}

object BronzeWriterSpec {

  /** As many fields as a wide struct of a source has: more than Spark analysed, joined in a row. */
  private val ManyFields = 600

  /**
   * A reader of JSON that takes only what RFC 8259 has: no `NaN` nor `Infinity`, no quote but the
   * double one, no name twice, nothing after the value. Numbers with a fraction are read exactly.
   */
  val StrictJson: JsonMapper = JsonMapper
    .builder()
    .disable(
      JsonReadFeature.ALLOW_NON_NUMERIC_NUMBERS,
      JsonReadFeature.ALLOW_SINGLE_QUOTES,
      JsonReadFeature.ALLOW_UNQUOTED_FIELD_NAMES,
      JsonReadFeature.ALLOW_JAVA_COMMENTS,
      JsonReadFeature.ALLOW_LEADING_ZEROS_FOR_NUMBERS,
      JsonReadFeature.ALLOW_UNESCAPED_CONTROL_CHARS,
      JsonReadFeature.ALLOW_TRAILING_COMMA
    )
    .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
    .enable(
      DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
      DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS
    )
    .build()

  /**
   * A point that rows pass as they are computed, where a test holds a write: after Delta has
   * started its transaction, and before it commits.
   */
  final class Gate {
    private val arrived = new CountDownLatch(1)
    private val opened = new CountDownLatch(1)

    def pass(): Unit = {
      arrived.countDown()
      if (!opened.await(2, TimeUnit.MINUTES))
        throw new IllegalStateException("the gate was never opened")
    }

    def awaitArrival(): Unit =
      if (!arrived.await(2, TimeUnit.MINUTES))
        throw new IllegalStateException("no row got to the gate")

    def open(): Unit = opened.countDown()
  }

  object Gate {
    @volatile private var current = new Gate

    /** A new gate, closed, which the rows computed from now on pass. */
    def close(): Gate = {
      current = new Gate
      current
    }

    // Not folded into the plan when it is optimised: the rows are held where they are computed.
    val passing = udf { (value: String) =>
      current.pass()
      value
    }.asNondeterministic()
  }
}
