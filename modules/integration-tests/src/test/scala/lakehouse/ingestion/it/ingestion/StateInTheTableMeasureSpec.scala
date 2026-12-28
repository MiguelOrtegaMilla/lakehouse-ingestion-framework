package lakehouse.ingestion.it.ingestion

import java.nio.file.{Files, Path, Paths}
import java.net.URI
import java.util.UUID

import scala.jdk.CollectionConverters._

import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.engine.Engine
import io.delta.kernel.utils.CloseableIterable
import io.delta.kernel.{Operation, Table}
import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.support.StressTest
import lakehouse.ingestion.logstore.PostgresLogStore
import org.apache.spark.sql.delta.actions.DomainMetadata
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.functions.{col, concat, expr, format_string, lit}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A measurement, and no test of the engine: what it costs to keep the state of a sequence in its
 * table (discovery §17, E12), on the LogStore of the engine and a real PostgreSQL. No code of the
 * engine is changed for it: the engine runs its batches as it does, and what would be added to
 * a batch is made here, beside them.
 *
 *  - '''commit''': a small batch of the engine from end to end, a file of ten records, and
 *    beside it each way of saying the state of that batch in a commit of its own before its
 *    rows: a domain said by Kernel, a domain said by a transaction of delta-spark, and a row of
 *    a table of state apart, appended and merged by the public interface. And what a run would
 *    pay to read that state before it plans, by Kernel and by delta-spark.
 *  - '''domains''': a table with the domains of a thousand sequences: its checkpoint, what a
 *    process pays to load its state, and a commit of one domain more.
 *  - '''files''': what two columns more, the size and the time of the file of a row beside its
 *    path, add to the files of a table of Bronze, and what it costs to take from the rows the
 *    files that they name.
 *
 * What it says is printed, each line starting with `MEASURE`. '''Its numbers are of this
 * machine, with a local disk, a PostgreSQL in a container beside it and `local[2]`.''' No case
 * is run unless it is asked for (`MEASURE_CASES=commit,domains,files` or `all`), as a stress run.
 */
final class StateInTheTableMeasureSpec extends AnyFunSuite with Matchers with IngestionSuite {

  import StateInTheTableMeasureSpec._

  private lazy val kernel: Engine = {
    val conf = spark.sessionState.newHadoopConf()
    conf.set("io.delta.kernel.logStore.file.impl", classOf[PostgresLogStore].getName)
    DefaultEngine.create(conf)
  }

  private def byKernel(path: String, domain: String, value: String): Long = {
    val transaction = Table
      .forPath(kernel, path)
      .createTransactionBuilder(kernel, "lakehouse-ingestion/measure", Operation.MANUAL_UPDATE)
      .withDomainMetadataSupported()
      .withMaxRetries(0)
      .build(kernel)
    transaction.addDomainMetadata(domain, value)
    transaction.commit(kernel, CloseableIterable.emptyIterable()).getVersion
  }

  private def bySpark(path: String, domains: Seq[(String, String)]): Long =
    DeltaLog
      .forTable(spark, path)
      .startTransaction(None)
      .commit(
        domains.map { case (domain, value) => DomainMetadata(domain, value, removed = false) },
        DeltaOperations.ManualUpdate
      )

  private def readByKernel(path: String, domain: String): Boolean =
    Table.forPath(kernel, path).getLatestSnapshot(kernel).getDomainMetadata(domain).isPresent

  private def readBySpark(path: String, domain: String): Boolean =
    DeltaLog.forTable(spark, path).update().domainMetadata.exists(_.domain == domain)

  private def said(what: String, times: Seq[Double], of: Option[(String, Double)] = None): Unit = {
    val sorted = times.sorted
    val median = sorted(sorted.size / 2)
    val share = of.fold("") { case (name, whole) =>
      f", ${median * 100 / whole}%.1f %% of $name"
    }
    info(
      f"MEASURE $what: median $median%.0f ms, least ${sorted.head}%.0f, most ${sorted.last}%.0f" +
        f" (${times.size} times)$share"
    )
  }

  if (Asked("commit"))
    test(
      "commit: the state of a small batch said in a commit of its own, beside the batch",
      StressTest
    ) {
      val orders = fileSource()
      def file(number: Int): Unit = {
        val records = (0 until 10).map(record => s"${number * 10 + record},10.50")
        drop(
          orders,
          f"orders-$number%04d.csv",
          ("id,amount" +: records).mkString("", "\n", "\n")
        ): Unit
      }
      val domain = s"lakehouse.ingestion/${orders.id.value}/bronze"
      (1 to Warm).foreach { number => file(number); ingested(launch(orders)) }
      val path = bronze(orders).uri
      byKernel(path, domain, state(0)) // the table is given the feature, once
      bySpark(path, Seq(domain -> state(0)))
      readByKernel(path, domain) shouldBe true
      readBySpark(path, domain) shouldBe true

      // As the engine would do it: the state of the batch, and then the batch.
      val interleaved = (Warm + 1 to Warm + Times).map { number =>
        file(number)
        val saying = timed(byKernel(path, domain, state(number)))
        val batch = timed(ingested(launch(orders)))
        (saying, batch)
      }
      val batch = interleaved.map(_._2).sorted.apply(Times / 2)
      said("a batch of the engine, a file of ten records, from end to end", interleaved.map(_._2))
      val whole = Some("the batch" -> batch)
      said("a domain said by Kernel before each batch", interleaved.map(_._1), whole)
      said(
        "a domain said by a transaction of delta-spark",
        (1 to Times).map(number => timed(bySpark(path, Seq(domain -> state(number))))),
        whole
      )

      // A table of state apart, one row for a sequence, by the public interface alone.
      val apart = tablePath("state")
      def row(number: Int) =
        spark
          .range(1)
          .select(
            lit(domain).as("sequence"),
            lit(number.toLong).as("batch"),
            lit(state(number)).as("state")
          )
      row(0).write.format("delta").save(apart)
      def appended(number: Int): Unit =
        row(number).write
          .format("delta")
          .mode("append")
          .option("txnAppId", domain)
          .option("txnVersion", number.toLong)
          .save(apart)
      def merged(number: Int): Unit =
        DeltaTable
          .forPath(spark, apart)
          .as("held")
          .merge(row(number).as("said"), "held.sequence = said.sequence")
          .whenMatched()
          .updateAll()
          .whenNotMatched()
          .insertAll()
          .execute(): Unit
      (1 to Warm).foreach(appended)
      said(
        "a row appended to a table of state apart",
        (Warm + 1 to Warm + Times).map(number => timed(appended(number))),
        whole
      )
      (1 to Warm).foreach(merged)
      said(
        "a row merged into a table of state apart",
        (Warm + 1 to Warm + Times).map(number => timed(merged(number))),
        whole
      )

      // What a run would pay before it plans, to hold its copy to the table.
      said(
        "the state read by Kernel, the table loaded anew",
        (1 to Times).map(_ => timed(readByKernel(path, domain))),
        whole
      )
      said(
        "the state read by delta-spark, the table known",
        (1 to Times).map(_ => timed(readBySpark(path, domain))),
        whole
      )
      said(
        "the state read by delta-spark, the table loaded anew",
        (1 to Times).map { _ => DeltaLog.clearCache(); timed(readBySpark(path, domain)) },
        whole
      )
      said(
        "the last batch of the sequence asked of the table, as a run asks it today",
        (1 to Times).map(_ => timed(delta.lastVersion(bronze(orders), batchId(orders, 1).app))),
        whole
      )
      info(
        s"MEASURE the table after it: version ${tableVersion(orders)}, ${rowsOf(orders).size} rows"
      )
      rowsOf(orders).size shouldBe (Warm + Times) * 10
    }

  if (Asked("domains"))
    test("domains: a table with the domains of a thousand sequences", StressTest) {
      val path = tablePath("thousand")
      spark.range(0, 10).toDF("id").write.format("delta").save(path)
      DeltaTable.forPath(spark, path).addFeatureSupport("domainMetadata")
      def loadedAnew(): Double = { DeltaLog.clearCache(); timed(readBySpark(path, sequence(1))) }
      def checkpoint(): Long = {
        val log = DeltaLog.forTable(spark, path)
        val snapshot = log.update()
        log.checkpoint(snapshot)
        sizeOf(path, name => name.contains(f"${snapshot.version}%020d.checkpoint"))
      }
      bySpark(path, Seq(sequence(1) -> state(1)))
      val one = checkpoint()
      said("a table with one domain loaded anew by delta-spark", (1 to 10).map(_ => loadedAnew()))
      said("and by Kernel", (1 to 10).map(_ => timed(readByKernel(path, sequence(1)))))

      val saying =
        timed(bySpark(path, (1 to 1000).map(number => sequence(number) -> state(number))))
      info(f"MEASURE a thousand domains said in one commit: $saying%.0f ms")
      val thousand = checkpoint()
      info(
        s"MEASURE the checkpoint of the table: $one bytes with one domain, $thousand with a thousand"
      )
      info(s"MEASURE its checksums: ${sizeOf(path, _.endsWith(".crc"))} bytes in all")
      said(
        "a table with a thousand domains loaded anew by delta-spark",
        (1 to 10).map(_ => loadedAnew())
      )
      said("and by Kernel", (1 to 10).map(_ => timed(readByKernel(path, sequence(1)))))
      said(
        "one domain more said by Kernel in that table",
        (1 to 10).map(number => timed(byKernel(path, sequence(7), state(number))))
      )
      said(
        "one domain more said by a transaction of delta-spark",
        (1 to 10).map(number => timed(bySpark(path, Seq(sequence(8) -> state(number)))))
      )
    }

  for ((perFile, said) <- Seq(1000L -> "a thousand", 10L -> "ten") if Asked("files"))
    test(
      s"files: a million rows of files of $said rows each, with the size and the time",
      StressTest
    ) {
      val files = Rows / perFile
      val file = (col("id") / perFile).cast("long")
      val rows = spark
        .range(0, Rows)
        .repartition(8)
        .select(
          col("id"),
          (col("id") % 9973).cast("decimal(12,2)").as("amount"),
          concat(lit("customer-"), col("id") % 50000).as("customer"),
          expr("timestamp'2026-12-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, id)")
            .as("updated_at"),
          lit(UUID.randomUUID().toString).as("_run_id"),
          lit(7L).as("_batch_seq"),
          expr("timestamp'2026-12-27 10:00:00'").as("_ingested_at"),
          concat(
            lit("shop_orders/2026-12/"),
            format_string("orders-%08d.csv", file)
          ).as("_source_file"),
          (lit(4096L) + (file * 7919L) % 1000000L).as("_source_file_size"),
          expr(
            "timestamp'2026-12-20 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, floor(id / " + perFile + ") * 37)"
          )
            .as("_source_file_modified_at")
        )
      val (path, alone) = (tablePath(s"three-$perFile"), tablePath(s"path-$perFile"))
      rows.write.format("delta").save(path)
      rows.drop("_source_file_size", "_source_file_modified_at").write.format("delta").save(alone)
      val (three, one) = (
        sizeOf(path, _.endsWith(".parquet"), log = false),
        sizeOf(alone, _.endsWith(".parquet"), log = false)
      )
      info(
        f"MEASURE the files of the table, $files files of the source: $one bytes with the path alone, " +
          f"$three with the size and the time: ${(three - one) * 100.0 / one}%.1f %% more, " +
          f"${(three - one).toDouble / Rows}%.2f bytes a row"
      )
      def named(): Long =
        spark.read
          .format("delta")
          .load(path)
          .select("_source_file", "_source_file_size", "_source_file_modified_at")
          .distinct()
          .count()
      named() shouldBe files
      StateInTheTableMeasureSpec.this.said(
        s"the $files files that the rows name, taken from the rows",
        (1 to 5).map(_ => timed(named()))
      )
    }

  private def sizeOf(path: String, named: String => Boolean, log: Boolean = true): Long = {
    val root = Paths.get(URI.create(path))
    val directory = if (log) root.resolve("_delta_log") else root
    val stream = Files.list(directory)
    try
      stream
        .iterator()
        .asScala
        .toSeq
        .filter(file => Files.isRegularFile(file) && named(file.getFileName.toString))
        .map(file => Files.size(file: Path))
        .sum
    finally stream.close()
  }
}

object StateInTheTableMeasureSpec {

  private val Warm = 5
  private val Times = 20
  private val Rows = 1000000L

  private val Cases: Set[String] =
    sys.env.get("MEASURE_CASES").toSeq.flatMap(_.split(',')).map(_.trim).filter(_.nonEmpty).toSet

  private object Asked {
    def apply(name: String): Boolean = Cases.contains("all") || Cases.contains(name)
  }

  private def sequence(number: Int): String = f"lakehouse.ingestion/shop.source_$number%04d/bronze"

  /** The state of a batch as it would be said: what was before it and what is after it. */
  private def state(batch: Int): String =
    s"""{"version":1,"control_plane":"0b6c1f0e-5d3a-4a51-9d6e-2f6f3c1f9a10","batch":$batch,""" +
      s""""run":"${UUID
          .randomUUID()}","plan":"sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",""" +
      """"before":{"watermark":{"version":1,"value":"2026-12-27T10:00:00.000000Z"}},""" +
      """"after":{"watermark":{"version":1,"value":"2026-12-27T10:05:00.000000Z"}}}"""

  private def timed[A](body: => A): Double = {
    val from = System.nanoTime()
    body: Unit
    (System.nanoTime() - from) / 1e6
  }
}
