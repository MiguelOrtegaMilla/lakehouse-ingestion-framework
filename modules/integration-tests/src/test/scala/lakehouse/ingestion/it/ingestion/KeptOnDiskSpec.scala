package lakehouse.ingestion.it.ingestion

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.silver.SilverSequence
import lakehouse.ingestion.it.silver.SilverRunsSuite
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a batch keeps of the rows of its read, apart from their source, is on the local disk of
 * Spark and nowhere else (`StorageLevel.DISK_ONLY`): the rows of a batch of files, the lines of
 * one of JSON, and the keys that a reconciliation reads of its source. Kept in memory, they
 * would take the memory that the write of the batch sorts and merges in, and go to the disk all
 * the same when it runs short, unpacked. A session of the engine compresses what it keeps
 * (`Profile.EngineSpark.RddCompress`).
 *
 * What Spark keeps is asked of it once the read is made and before anything is written, at
 * `FaultPoint.AfterRead`. What Delta keeps of the state of a table is none of it.
 */
final class KeptOnDiskSpec
    extends AnyFunSuite
    with Matchers
    with JdbcIngestionSuite
    with SilverRunsSuite {

  /** What Spark keeps of rows, each with its size in memory and on disk. */
  private def kept(): Seq[(Long, Long)] =
    spark.sparkContext.getRDDStorageInfo.toSeq
      .filterNot(info => Option(info.name).exists(_.startsWith("Delta Table State")))
      .map(info => (info.memSize, info.diskSize))

  private def onDiskAlone(found: Seq[(Long, Long)]): Unit = {
    found should not be empty
    found.foreach { case (memory, disk) =>
      memory shouldBe 0L
      disk should be > 0L
    }
  }

  /** What Spark keeps when a batch of `source` into Bronze has made its read. */
  private def keptByABatchOf(source: Source): Seq[(Long, Long)] = {
    var found = Seq.empty[(Long, Long)]
    ingested(launch(source, service(hooks = hookAt(FaultPoint.AfterRead)(_ => found = kept()))))
    found
  }

  test("the rows of a batch of files of CSV are kept on the local disk of Spark alone") {
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    onDiskAlone(keptByABatchOf(source))
  }

  test("the lines of a batch of files of JSON are kept on the local disk of Spark alone") {
    val source = orders(format = "json")
    drop(source, "a.json", "{\"id\":\"1\",\"amount\":\"10\"}\n{\"id\":\"2\",\"amount\":\"20\"}\n")
    onDiskAlone(keptByABatchOf(source))
  }

  test("the keys that a reconciliation reads of its source are kept on the local disk alone") {
    asOwner { c =>
      execute(
        c,
        "CREATE TABLE kept_keys (id int PRIMARY KEY, name text, updated_at timestamptz NOT NULL)"
      )
      execute(
        c,
        "INSERT INTO kept_keys SELECT g, 'n' || g, now() - interval '1 hour' " +
          "FROM generate_series(1, 100) g"
      )
    }
    val id = newSourceId().value
    val path = id.replace('.', '/')
    val source = Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector:
           |  type: jdbc
           |  connection:
           |    url: "${pg.jdbcUrl("sales")}"
           |    user: sales_ro
           |    password: { secretRef: "env:SALES_RO_PASSWORD" }
           |    tls: { mode: disable }
           |  table: public.kept_keys
           |load: { mode: incremental, watermark: { column: updated_at, safety_margin: 60s } }
           |keys: [id]
           |deletes: { strategy: key_reconciliation }
           |targets:
           |  bronze: { table: bronze/$path }
           |  silver: { table: silver/$path, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
    ingested(launch(source, reading()))
    ingested(toSilver(source))

    var found = Seq.empty[(Long, Long)]
    ingested(
      reading(hookAt(FaultPoint.AfterRead)(_ => found = kept())).reconcile(
        SilverSequence
          .reconciling(
            source,
            Nil,
            None,
            spark,
            lakeRoot,
            database,
            stagesFrom,
            connectors.bind(source)
          ),
        versionOf(source)
      )
    )
    onDiskAlone(found)
  }
}
