package lakehouse.ingestion.it.ingestion

import java.net.URI
import java.nio.file.{Files, Paths}
import java.util.UUID

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.core.config.{ConnectorKind, EngineColumns, Source, TableLocation}
import lakehouse.ingestion.core.control.{Layer, LeaseKey, OperatorRequest, TxnAppId}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.{Batches, ProcessedFiles, SavedStates}
import lakehouse.ingestion.engine.delta.DeltaTableTransactions
import lakehouse.ingestion.engine.operator.OperatorActions.{Recovered, WouldRecover}
import lakehouse.ingestion.engine.operator.StateRecovery.Look
import lakehouse.ingestion.engine.operator.{OperatorActions, StateRecovery}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.StressTest
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.functions.{col, concat, lit}
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Measurements, and no test of the engine: what `recover-state` takes by the size of what it
 * looks at, and what two questions that every run asks cost it (discovery §17, E12; ADR-0037
 * §7, §9).
 *
 *  - '''A recovery''' (`MEASURE_RECOVER_FILES=1000,100000`): the look of a dry run and the
 *    recovery of the sequence of a source in Bronze, in a control plane made anew, for a table
 *    that has that many files of another source and whose rows name that many files of this
 *    one. The files of the other source are in the log of the table and nowhere else, with the
 *    statistics that let a read of this source pass them over; the rows that name the files are
 *    in one file that is there. Each size is recovered three times, with the control plane lost
 *    before each: the first takes the state from the commit of the batch, and the others from
 *    the state that the recovery before saved.
 *  - '''The last batch with an output in a table''' (`MEASURE_BATCHES=10000`): the question
 *    that a run asks of the control plane before it plans (`Batches.lastWrittenTo`), for a
 *    sequence of that many batches of which only the first wrote to the table, and the run that
 *    asks it, which finds nothing new.
 *  - '''A run that finds nothing new''' (`MEASURE_NO_BATCH_FILES=100,10000,100000`): the run
 *    from end to end, and the question that it asks to know whether the state of its sequence
 *    is due, asked again right after it as the run left the log of its table: for how long the
 *    table keeps its log, as it says now, and one statement of the control plane. `warm`, the
 *    runs of one process; `cold`, with the cache of Delta emptied before each, as a process of
 *    its own has it.
 *
 * What it says is printed, each line starting with `MEASURE`. '''Its numbers are of this
 * machine, with a local disk, a PostgreSQL in a container beside it and `local[2]`.''' Nothing
 * is run unless it is asked for, as a stress run.
 */
final class RecoverStateMeasureSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with IngestionSuite {

  import RecoverStateMeasureSpec._

  private def actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "the control plane was lost").toOption.get

  private def logOf(table: TableLocation): DeltaLog =
    DeltaLog.forTable(spark, new HadoopPath(table.uri))

  private def landed(of: Source): Vector[ProcessedFiles.Named] = {
    val directory = directoryOf(of)
    Using.resource(Files.list(directory)) {
      _.iterator().asScala.toVector.map { file =>
        ProcessedFiles.Named(
          s"${directory.getFileName}/${file.getFileName}",
          Files.size(file),
          Files.getLastModifiedTime(file).toMillis
        )
      }
    }
  }

  private def of(source: Source): StateRecovery.Of =
    StateRecovery.Of(
      source,
      Layer.Bronze,
      None,
      Some(connectors.bind(source)),
      Some(() => landed(source))
    )

  /** A source of files with one batch of one row in its table. */
  private def withOneBatch(): Source = {
    val source = fileSource()
    drop(source, "a.csv", "id,name\n1,a\n")
    ingested(launch(source))
    source
  }

  /**
   * A table given `files` files more, of another source, in one commit. They are in its log and
   * nowhere else: with `passedOver`, each says that its rows are of that source, so that a read
   * of the rows of this one opens none of them.
   */
  private def filled(table: TableLocation, files: Int, passedOver: Boolean): Unit = {
    val log = logOf(table)
    val now = System.currentTimeMillis()
    val other = "measure.another"
    val stats =
      if (passedOver)
        s"""{"numRecords":10,"minValues":{"${EngineColumns.SourceId}":"$other"},""" +
          s""""maxValues":{"${EngineColumns.SourceId}":"$other"},""" +
          // Every statistic that the read of a recovery asks for: Delta opens a file that
          // lacks one of them, whatever the others say.
          s""""nullCount":{"${EngineColumns.SourceId}":0,"${EngineColumns.SourceFile}":10,""" +
          s""""${EngineColumns.SourceFileSize}":10,""" +
          s""""${EngineColumns.SourceFileModifiedAt}":10}}"""
      else """{"numRecords":10}"""
    val adds = (0 until files).map { number =>
      AddFile(
        path = f"part-$number%05d-${UUID.randomUUID()}-c000.snappy.parquet",
        partitionValues = Map.empty,
        size = 1200L + number % 300,
        modificationTime = now,
        dataChange = true,
        stats = stats
      )
    }
    val took = timed(log.startTransaction(None).commit(adds, DeltaOperations.ManualUpdate))
    // A checkpoint, as a table of that size has one: what reads the table starts from it.
    log.checkpoint()
    info(
      f"MEASURE-FILLED table=${table.uri.split('/').takeRight(2).mkString("/")} " +
        f"files=${log.update().numOfFiles} commit_ms=$took%.0f"
    )
  }

  /**
   * The rows of the source in its table name `files` files more: its one row, once for each,
   * in one file that is written beside the others and added by a commit.
   */
  private def naming(table: TableLocation, source: Source, files: Int): Unit = {
    val rows = spark.read
      .format("delta")
      .load(table.uri)
      .where(col(EngineColumns.SourceId) === lit(source.id.value))
      .limit(1)
    val directory = directoryOf(source).getFileName.toString
    val more = rows
      .crossJoin(spark.range(files.toLong).toDF("n"))
      .withColumn(
        EngineColumns.SourceFile,
        concat(lit(s"$directory/more-"), col("n"), lit(".csv"))
      )
      .select(rows.columns.map(col): _*)
    val written = Files.createTempDirectory(workDir, "named-")
    more.coalesce(1).write.mode("overwrite").parquet(written.toString)
    val part = Using.resource(Files.list(written)) {
      _.iterator().asScala.find(_.getFileName.toString.endsWith(".parquet")).value
    }
    val name = s"part-named-${UUID.randomUUID()}-c000.snappy.parquet"
    Files.move(part, Paths.get(URI.create(table.uri)).resolve(name))
    val add = AddFile(
      path = name,
      partitionValues = Map.empty,
      size = Files.size(Paths.get(URI.create(table.uri)).resolve(name)),
      modificationTime = System.currentTimeMillis(),
      dataChange = true,
      stats = s"""{"numRecords":$files}"""
    )
    logOf(table).startTransaction(None).commit(Seq(add), DeltaOperations.ManualUpdate): Unit
  }

  /** One recovery of the sequence, in a control plane made anew: the look, and the action. */
  private def recoveredOnce(source: Source, files: Int, time: Int): Unit = {
    controlPlaneLost()
    epochsAligned(LeaseKey.of(source.id, Layer.Bronze))
    DeltaLog.clearCache()
    var would: WouldRecover = null
    val look = timed { would = actions.wouldRecover(of(source)) }
    val from = would.look match {
      case Look.Recoverable(_, todo) => todo.taken.value._1.name
      case other => fail(s"not recoverable: $other")
    }
    DeltaLog.clearCache()
    var recovered: Recovered = null
    val took = timed {
      recovered = actions.recover(of(source), versionOf(source), asked, None)
    }
    recovered match {
      case Recovered.By(_, _: OperatorActions.Outcome.Done) =>
      case other => fail(s"nothing was recovered: $other")
    }
    val recorded = asSuperuser { c =>
      query(
        c,
        "SELECT count(*)::text FROM control.processed_file WHERE source_id = ?",
        source.id.value
      ).head.head.toInt
    }
    info(
      f"MEASURE-RECOVER files=$files named=${would.files.value.named.size} time=$time " +
        f"from=${from.replace(' ', '_')} dry_run_ms=$look%.0f recover_ms=$took%.0f " +
        f"files_recorded=$recorded"
    )
  }

  if (RecoverSizes.nonEmpty)
    test(
      "recover-state of a sequence, by the files of its table and those that its rows name",
      StressTest
    ) {
      // What the machine and the JVM do first is in none of the measures.
      val warmed = withOneBatch()
      recoveredOnce(warmed, 0, 0)

      RecoverSizes.foreach { files =>
        val source = withOneBatch()
        filled(bronze(source), files, passedOver = true)
        naming(bronze(source), source, files)
        (1 to 3).foreach(recoveredOnce(source, files, _))
        // The source goes on after it.
        launch(source) shouldBe a[Outcome.NothingNew]
      }
    }

  if (BatchCounts.nonEmpty)
    test(
      "the last batch with an output in a table, in a sequence whose batches wrote nothing there",
      StressTest
    ) {
      BatchCounts.foreach { batches =>
        val source = withOneBatch()
        val app = TxnAppId.of(source.id, Layer.Bronze)
        // The batches after the first are copies of it that wrote to no table.
        asSuperuser { c =>
          update(c, "SET session_replication_role = replica")
          update(
            c,
            "INSERT INTO control.ingestion_batch SELECT (jsonb_populate_record(b, " +
              "jsonb_build_object('batch_seq', n, 'outputs', '[]'::jsonb))).* " +
              "FROM control.ingestion_batch b, generate_series(2, ?::int) n " +
              "WHERE b.txn_app_id = ?",
            (batches + 1).toString,
            app.value
          ) shouldBe batches
          update(c, "ANALYZE control.ingestion_batch")
        }
        val table = source.targets.bronze.table
        database.run(Batches.lastWrittenTo(_, app, table)).value.value shouldBe 1
        val asks = (1 to 30).map(_ => timed(database.run(Batches.lastWrittenTo(_, app, table))))
        val runs = (1 to 9).map(_ => timed(launch(source) shouldBe a[Outcome.NothingNew]))

        val plain = withOneBatch()
        val plainApp = TxnAppId.of(plain.id, Layer.Bronze)
        val plainTable = plain.targets.bronze.table
        val plainAsks =
          (1 to 30).map(_ => timed(database.run(Batches.lastWrittenTo(_, plainApp, plainTable))))
        val plainRuns = (1 to 9).map(_ => timed(launch(plain) shouldBe a[Outcome.NothingNew]))
        info(
          f"MEASURE-LAST-WRITTEN batches=$batches ask_median_ms=${median(asks)}%.2f " +
            f"ask_max_ms=${asks.max}%.2f run_median_ms=${median(runs)}%.0f " +
            f"one_batch_ask_median_ms=${median(plainAsks)}%.2f " +
            f"one_batch_run_median_ms=${median(plainRuns)}%.0f"
        )
      }
    }

  if (NoBatchSizes.nonEmpty)
    test(
      "a run that finds nothing new, and what it asks to know whether its state is due",
      StressTest
    ) {
      val warmed = withOneBatch()
      (1 to 4).foreach(_ => launch(warmed) shouldBe a[Outcome.NothingNew])

      NoBatchSizes.foreach { files =>
        val source = withOneBatch()
        val table = bronze(source)
        val app = TxnAppId.of(source.id, Layer.Bronze)
        filled(table, files, passedOver = false)
        Seq("warm", "cold").foreach { mode =>
          val runs = mutable.Buffer.empty[Double]
          val asks = mutable.Buffer.empty[Double]
          (1 to Times + 2).foreach { time =>
            Thread.sleep(200)
            if (mode == "cold") DeltaLog.clearCache()
            val run = timed(launch(source) shouldBe a[Outcome.NothingNew])
            // The question of the run, asked again as the run left the log of its table.
            val ask = timed {
              new DeltaTableTransactions(spark)
                .keepsLog(table)
                .exists(keeps => database.run(SavedStates.isDue(_, app, keeps))) shouldBe false
            }
            info(
              f"MEASURE-ROW files=$files mode=$mode time=$time run_ms=$run%.0f ask_ms=$ask%.1f"
            )
            // The first two of each way are not counted: the first after the table was filled
            // loads its log whole.
            if (time > 2) {
              runs += run
              asks += ask
            }
          }
          info(
            f"MEASURE-NO-BATCH files=$files mode=$mode times=${runs.size} " +
              f"run_median_ms=${median(runs)}%.0f run_min_ms=${runs.min}%.0f " +
              f"ask_median_ms=${median(asks)}%.1f ask_max_ms=${asks.max}%.1f"
          )
        }
      }
    }
}

object RecoverStateMeasureSpec {

  private def sizes(variable: String): Vector[Int] =
    sys.env.get(variable).toVector.flatMap(_.split(',')).map(_.trim.toInt)

  private val RecoverSizes: Vector[Int] = sizes("MEASURE_RECOVER_FILES")
  private val BatchCounts: Vector[Int] = sizes("MEASURE_BATCHES")
  private val NoBatchSizes: Vector[Int] = sizes("MEASURE_NO_BATCH_FILES")

  private val Times: Int = sys.env.get("MEASURE_TIMES").fold(12)(_.toInt)

  private def median(of: Iterable[Double]): Double = {
    val sorted = of.toVector.sorted
    (sorted(sorted.size / 2) + sorted((sorted.size - 1) / 2)) / 2
  }

  private def timed[A](body: => A): Double = {
    val from = System.nanoTime()
    body: Unit
    (System.nanoTime() - from) / 1e6
  }
}
