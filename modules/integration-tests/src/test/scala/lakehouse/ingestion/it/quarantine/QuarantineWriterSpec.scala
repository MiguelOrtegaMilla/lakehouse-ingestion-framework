package lakehouse.ingestion.it.quarantine

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path => LocalPath, Paths}
import java.sql.Timestamp
import java.time.Instant

import scala.jdk.CollectionConverters._
import scala.util.Using

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{
  PathTableLocator,
  RelativePath,
  RootUri,
  SchemaPolicy,
  SourceId
}
import lakehouse.ingestion.core.config.TableLocation
import lakehouse.ingestion.core.control.{BatchId, BatchSeq, Layer, Quarantine, RunId, TxnAppId}
import lakehouse.ingestion.engine.bronze.{BronzeBatch, BronzeWriter}
import lakehouse.ingestion.engine.delta.BatchWrite.{AlreadyThere, Written}
import lakehouse.ingestion.engine.delta.{BatchWrite, CommitMetadata, DeltaTableTransactions, Lake}
import lakehouse.ingestion.engine.quarantine.{QuarantineBatch, QuarantineWriter}
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.it.support.{CapturedLogs, SaidByHand}
import lakehouse.ingestion.logstore.{CommitContext, CountNotExpectedException}
import org.apache.logging.log4j.Level
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.{LongType, StringType, TimestampType}
import org.apache.spark.sql.{DataFrame, Row}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * The writer of a quarantine on real tables, through the coordinated LogStore (P5.9): what is
 * kept of a record that was rejected, that the records of a batch are written once, and that a
 * table under the directory of the lake that is the engine's own is a table like any other.
 */
final class QuarantineWriterSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with EitherValues
    with CoordinatedDeltaSuite {

  private lazy val lakeDirectory: LocalPath = Files.createDirectories(workDir.resolve("lake"))
  private lazy val root = RootUri.parse(s"file://$lakeDirectory").value
  private lazy val locator = new PathTableLocator(root)
  private lazy val lake = new Lake(root, spark.sessionState.newHadoopConf())
  private lazy val delta = new DeltaTableTransactions(spark)

  private val setApartAt = Instant.parse("2026-11-19T10:15:30.123456Z")

  private var count = 0

  /** A source of its own for each test, and so a quarantine of its own. */
  private def newSource(): SourceId = {
    count += 1
    SourceId.parse(s"shop.returns_$count").value
  }

  private def quarantineOf(source: SourceId): TableLocation =
    locator.locate(Quarantine.table(source, Layer.Bronze))

  private def batch(source: SourceId, seq: Long, run: RunId = RunId.generate()): QuarantineBatch =
    QuarantineBatch(
      run,
      source,
      BatchId(TxnAppId.of(source, Layer.Bronze), BatchSeq.of(seq).value),
      setApartAt
    )

  private def write(batch: QuarantineBatch, records: DataFrame) =
    new QuarantineWriter(lake, delta, CommitContext.forRun(batch.run.uuid))
      .write(quarantineOf(batch.source), batch, records)

  /** Records as a read sets them apart: the file of each, and its text. */
  private def unparsed(records: (String, String)*): DataFrame = {
    val session = spark
    import session.implicits._
    records.toDF("_source_file", "_record")
  }

  private def read(table: TableLocation): DataFrame = spark.read.format("delta").load(table.uri)

  test("a record is kept as it was, with its file, its batch, the run, and why it is there") {
    val source = newSource()
    val first = batch(source, 1)
    val table = quarantineOf(source)

    write(
      first,
      unparsed("returns/a.csv" -> "3", "returns/b.json" -> """{"id": 7, "broken""")
    ) shouldBe Written(0, conflicts = 0, rows = Some(2))

    val written = read(table)
    written.schema.fields.map(field => field.name -> field.dataType).toSeq shouldBe Seq(
      "run_id" -> StringType,
      "batch_seq" -> LongType,
      "source_file" -> StringType,
      "error_type" -> StringType,
      "error_detail" -> StringType,
      "raw_record" -> StringType,
      "quarantined_at" -> TimestampType
    )
    written.schema.fieldNames.toSeq shouldBe Quarantine.Columns
    val at = Timestamp.from(setApartAt)
    written.orderBy("source_file").collect().toSeq shouldBe Seq(
      Row(first.run.toString, 1L, "returns/a.csv", "unparsed", null, "3", at),
      Row(first.run.toString, 1L, "returns/b.json", "unparsed", null, """{"id": 7, "broken""", at)
    )

    // The commit says its batch, the table has the transaction of the batch, and the LogStore
    // has the run in the entry of the commit: as a commit to Bronze.
    DeltaTable
      .forPath(spark, table.uri)
      .history(1)
      .select("userMetadata")
      .head()
      .getString(0) shouldBe CommitMetadata(first.run, source, first.id).text
    delta.lastVersion(table, first.id.app) shouldBe Some(1)
    delta.committedAt(table, first.id) shouldBe Some(0)
    entry(table.uri, 0).runId shouldBe Some(first.run.uuid)
  }

  test("a record that a read says more of is kept with why: its type, and what more it knows") {
    val source = newSource()
    val first = batch(source, 1)
    val session = spark
    import session.implicits._
    val records = Seq(
      ("in/a.json", """{"id":"1","id":"2"}""", "duplicate_field", "the field 'id' twice"),
      ("in/a.json", """{"id":"3"} x""", "trailing_text", "text after the object, from column 12"),
      ("in/a.json", "not json", "unparsed", null)
    ).toDF("_source_file", "_record", "_error_type", "_error_detail")

    write(first, records) shouldBe Written(0, conflicts = 0, rows = Some(3))

    read(quarantineOf(source))
      .select("error_type", "error_detail", "raw_record")
      .orderBy("error_type")
      .collect()
      .toSeq shouldBe Seq(
      Row("duplicate_field", "the field 'id' twice", """{"id":"1","id":"2"}"""),
      Row("trailing_text", "text after the object, from column 12", """{"id":"3"} x"""),
      Row("unparsed", null, "not json")
    )
    // The types are those of the model, for whoever reads the quarantine.
    Quarantine.ErrorType.All shouldBe Seq("unparsed", "trailing_text", "duplicate_field")
  }

  test("the quarantine of a source is under the engine's own directory of the lake") {
    val source = newSource()
    val table = quarantineOf(source)

    write(batch(source, 1), unparsed("returns/a.csv" -> "3")) shouldBe Written(
      0,
      conflicts = 0,
      rows = Some(1)
    )

    // A directory whose name starts with `_`, which no source can name as a target, holds a
    // table that Delta writes, reads and lists as any other.
    table.uri shouldBe s"${root.value}/_quarantine/bronze/${source.value}"
    RelativePath.parse(s"_quarantine/bronze/${source.value}").isLeft shouldBe true
    val directory = Paths.get(URI.create(table.uri))
    Files.isDirectory(directory.resolve("_delta_log")) shouldBe true
    directory.getParent.getParent shouldBe lakeDirectory.resolve("_quarantine")
    read(table).count() shouldBe 1L
    spark.sql(s"SELECT raw_record FROM delta.`${table.uri}`").head().getString(0) shouldBe "3"
    write(batch(source, 2), unparsed("returns/b.csv" -> "4")) shouldBe Written(
      1,
      conflicts = 0,
      rows = Some(1)
    )
    read(table).count() shouldBe 2L
    DeltaTable.forPath(spark, table.uri).history().count() shouldBe 2L
  }

  test("the records of a batch are written once, whoever writes them again") {
    val source = newSource()
    val first = batch(source, 1)
    val records = unparsed("returns/a.csv" -> "3")
    write(first, records) shouldBe Written(0, conflicts = 0, rows = Some(1))

    // The run that replays the batch, and the one that should have stopped.
    write(batch(source, 1), records) shouldBe AlreadyThere(Some(0))
    write(first, unparsed("returns/a.csv" -> "something else")) shouldBe AlreadyThere(Some(0))

    read(quarantineOf(source)).select("raw_record", "run_id").collect().toSeq shouldBe
      Seq(Row("3", first.run.toString))
    versionOf(quarantineOf(source).uri) shouldBe 0L
  }

  test(
    "records that a commit that says no run holds under the number of a batch, made while " +
      "the batch is written, are not taken for the write's"
  ) {
    // Delta skips a write under a number that its table has, without a word. Every commit that
    // the engine makes under the number of a batch says its run, so one that says none is of
    // no run of the engine, and is another's as much as one that says another run: whoever
    // asked for the write looks at whose it is before it takes the batch (ADR-0037 §8).
    val source = newSource()
    val table = quarantineOf(source)
    write(batch(source, 1), unparsed("returns/a.csv" -> "1")) shouldBe
      Written(0, conflicts = 0, rows = Some(1))
    val second = batch(source, 2)

    // Between the question that the write asks its table and its commit, where Delta finds
    // the number there: a writer that goes around the engine, with the transaction of the
    // batch and a commit that says nothing of itself.
    val late = new QuarantineWriter(
      lake,
      delta,
      CommitContext.forRun(second.run.uuid),
      held = BatchWrite.Held(
        None,
        given = { records =>
          read(table).write
            .format("delta")
            .mode("append")
            .option("txnAppId", second.id.app.value)
            .option("txnVersion", second.id.seq.value)
            .save(table.uri)
          records
        }
      )
    ).write(table, second, unparsed("returns/b.csv" -> "2"))

    late shouldBe AlreadyThere(Some(1))
    // What the table has under the number is what the other wrote, and nothing of the write.
    read(table).select("source_file").collect().toSeq shouldBe
      Seq(Row("returns/a.csv"), Row("returns/a.csv"))
    versionOf(table.uri) shouldBe 1L
  }

  test("the records of a batch are held to as many as its run set apart (ADR-0032)") {
    val source = newSource()
    val first = batch(source, 1)
    val records = unparsed("returns/a.csv" -> "3", "returns/a.csv" -> "4")
    def heldTo(count: Long): QuarantineWriter =
      new QuarantineWriter(
        lake,
        delta,
        CommitContext.forRun(first.run.uuid),
        BatchWrite.Held(Some(CommitContext.Expected.exactly("numOutputRows", count)))
      )

    val refused = intercept[Exception](heldTo(3L).write(quarantineOf(source), first, records))
    Iterator
      .iterate[Throwable](refused)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case e: CountNotExpectedException => e.said } shouldBe Some(Right(2L))
    DeltaLog.forTable(spark, quarantineOf(source).uri).update().version shouldBe -1L

    heldTo(2L).write(quarantineOf(source), first, records) shouldBe
      Written(0, conflicts = 0, rows = Some(2))
  }

  test("a text is kept whatever it holds: no value of it is read as anything") {
    val source = newSource()
    val texts = Seq(
      "",
      " ",
      "a,b,\"c",
      "tab\there",
      "ñandú, 数据, 😀",
      "two\nlines",
      "'; DROP TABLE quarantine; --",
      "x" * 100000
    )

    write(
      batch(source, 1),
      unparsed(texts.zipWithIndex.map { case (text, i) => f"returns/$i%02d.csv" -> text }: _*)
    )

    read(quarantineOf(source))
      .orderBy("source_file")
      .select("raw_record")
      .collect()
      .map(_.getString(0))
      .toSeq shouldBe texts
  }

  test("the log of a quarantine has no text of a record, and nor has what Delta logs of it") {
    val source = newSource()
    val table = quarantineOf(source)
    val held = "PERSON-OMEGA"

    // Every logger, as low as it logs, while the table is made, written again and read: Delta
    // logs each snapshot that it makes of a table, with the statistics of its files.
    val (_, heard) = CapturedLogs.everything(Level.ALL)(_.contains(held)) {
      write(
        batch(source, 1),
        unparsed("returns/a.csv" -> s"$held,1,extra", "returns/b.csv" -> s"zz $held")
      )
      write(batch(source, 2), unparsed("returns/c.csv" -> s"$held again"))
      read(table).where("batch_seq = 2").count() shouldBe 1L
    }
    withClue(heard.kept.map(line => s"${line.level} ${line.message.take(120)}").mkString("\n")) {
      heard.kept shouldBe empty
    }
    heard.loggers.exists(_.startsWith("org.apache.spark.sql.delta")) shouldBe true

    // The table says which of its columns statistics are kept of: not the text, nor its detail.
    DeltaLog
      .forTable(spark, table.uri)
      .update()
      .metadata
      .configuration
      .get(QuarantineWriter.StatsColumnsProperty) shouldBe
      Some("run_id,batch_seq,source_file,error_type,quarantined_at")
    // So no file of its log has the text of a record: its commits, nor its checksums.
    val log = Using.resource(Files.list(Paths.get(new URI(table.uri)).resolve("_delta_log"))) {
      _.iterator.asScala.filter(Files.isRegularFile(_)).toVector
    }
    val commits = log.filter(_.toString.endsWith(".json"))
    commits should have size 2
    log.foreach { file =>
      withClue(s"${file.getFileName}: ") {
        new String(Files.readAllBytes(file), UTF_8) should not include held
      }
    }
    // The statistics that a read asks by are kept.
    new String(Files.readAllBytes(commits.head), UTF_8) should include("minValues")
    // And the records are in the table, whole.
    read(table).select("raw_record").collect().map(_.getString(0)).toSeq should
      contain theSameElementsAs Seq(s"$held,1,extra", s"zz $held", s"$held again")
  }

  test(
    "a compaction of a quarantine leaves no text of a record in its log, nor in what Delta logs"
  ) {
    // ADR-0033 §5: the files that an OPTIMIZE writes keep the statistics that the table says,
    // those of the columns that a record is asked for by, and none of its text.
    val source = newSource()
    val table = quarantineOf(source)
    val held = "PERSON-SIGMA"
    write(batch(source, 1), unparsed("returns/a.csv" -> s"$held,1,extra"))
    write(batch(source, 2), unparsed("returns/b.csv" -> s"zz $held"))
    write(batch(source, 3), unparsed("returns/c.csv" -> s"$held again"))
    def files: Long = DeltaLog.forTable(spark, table.uri).update().numOfFiles
    files shouldBe 3L

    val (_, heard) = CapturedLogs.everything(Level.ALL)(_.contains(held)) {
      CommitContext.forRun(RunId.generate().uuid).attribute {
        DeltaTable.forPath(spark, table.uri).optimize().executeCompaction(): Unit
      }
      read(table).where("batch_seq = 2").count() shouldBe 1L
    }
    withClue(heard.kept.map(line => s"${line.level} ${line.message.take(120)}").mkString("\n")) {
      heard.kept shouldBe empty
    }

    // It put the files of the three batches together, in a commit of its own.
    files shouldBe 1L
    val log = Using.resource(Files.list(Paths.get(new URI(table.uri)).resolve("_delta_log"))) {
      _.iterator.asScala.filter(Files.isRegularFile(_)).toVector
    }
    val commits = log.filter(_.toString.endsWith(".json")).sorted
    commits should have size 4
    val compaction = new String(Files.readAllBytes(commits.last), UTF_8)
    compaction should include(""""operation":"OPTIMIZE"""")
    // The file that it wrote has the statistics of the columns that the quarantine says, and of
    // no other: nothing of the text of a record, nor of its detail.
    compaction should include("minValues")
    compaction should include("quarantined_at")
    compaction should not include "raw_record"
    compaction should not include "error_detail"
    log.foreach { file =>
      withClue(s"${file.getFileName}: ") {
        new String(Files.readAllBytes(file), UTF_8) should not include held
      }
    }
    // And the records are in the table, whole, each under the batch that set it apart.
    read(table).select("batch_seq", "raw_record").collect().toSeq.map { row =>
      row.getLong(0) -> row.getString(1)
    } should contain theSameElementsAs
      Seq(1L -> s"$held,1,extra", 2L -> s"zz $held", 3L -> s"$held again")
  }

  test("the quarantine and the data of a batch are two tables, each with the batch once") {
    // One sequence, and each table keeps its own place in it (ADR-0005 §2): a batch whose
    // quarantine is written is not one whose data is.
    val source = newSource()
    val first = batch(source, 1)
    val data = locator.locate(RelativePath.parse(s"bronze/${source.value}").value)
    write(first, unparsed("returns/a.csv" -> "3")) shouldBe Written(
      0,
      conflicts = 0,
      rows = Some(1)
    )

    delta.lastVersion(quarantineOf(source), first.id.app) shouldBe Some(1)
    delta.lastVersion(data, first.id.app) shouldBe None

    val session = spark
    import session.implicits._
    new BronzeWriter(lake, delta, CommitContext.forRun(first.run.uuid)).write(
      data,
      BronzeBatch(first.run, source, first.id, setApartAt, SaidByHand.NoWatermark),
      Seq("1").toDF("id"),
      SchemaPolicy.Default,
      Map.empty,
      Vector.empty
    ) shouldBe Written(0, conflicts = 0, rows = Some(1))
    delta.lastVersion(data, first.id.app) shouldBe Some(1)
    read(quarantineOf(source)).count() shouldBe 1L
    read(data).count() shouldBe 1L
  }
}
