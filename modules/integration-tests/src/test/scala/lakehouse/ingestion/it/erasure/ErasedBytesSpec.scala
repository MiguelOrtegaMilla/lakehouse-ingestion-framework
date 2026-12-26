package lakehouse.ingestion.it.erasure

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.time.temporal.ChronoUnit

import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.core.config.{ConnectorKind, Secret, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.MaskKey
import lakehouse.ingestion.it.support.ControlPlaneSchema.query
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Where the values of a person are in the storage, and that they are there no longer once the
 * person is erased and each table is vacuumed (ADR-0035; discovery §17, P12.4 g): a test of the
 * files themselves, and not of what a read of a table gives.
 *
 * Every file under the lake is looked into for the key of the person, for a value of a column
 * that is of the person, and for the mask that Silver has of that value: in the bytes of the
 * file as it is, which is where a commit, a checksum and the footer of a file of Parquet have
 * them; and, of a file of Parquet, in the values of its rows read back, which are compressed in
 * its bytes. The files of the source, in its landing zone, are not the lake's, and not looked
 * into: the source is whose to erase them from.
 *
 * That the search finds what is there is shown first: before the erasure it finds the values in
 * the files of each table and in the logs.
 */
final class ErasedBytesSpec extends AnyFunSuite with Matchers with LoneElement with ErasureSuite {

  private val Erin = "erin-4d1c7a"
  private val Mail = "erin.4d1c7a@example.test"
  private val Frank = "frank-92ab03"
  private val Gina = "gina-e07f55"

  private lazy val lake: Path = Paths.get(URI.create(lakeRoot.toString))

  /**
   * The files under the lake that have one of `needles`, by their paths under it: in their
   * bytes, or, of a file of Parquet, in a value of a row.
   */
  private def filesWith(needles: Seq[String]): Seq[String] = {
    val files =
      Using.resource(Files.walk(lake))(_.iterator.asScala.filter(Files.isRegularFile(_)).toVector)
    files
      .filter { file =>
        val bytes = Files.readAllBytes(file)
        def inItsBytes = needles.exists(needle => bytes.indexOfSlice(needle.getBytes(UTF_8)) >= 0)
        def inItsRows =
          file.getFileName.toString.endsWith(".parquet") && {
            val rows = spark.read.parquet(file.toUri.toString).toJSON.collect()
            needles.exists(needle => rows.exists(_.contains(needle)))
          }
        inItsBytes || inItsRows
      }
      .map(file => lake.relativize(file).toString)
      .sorted
  }

  /** The files that the table has now, by their paths under the lake. */
  private def liveIn(table: TableLocation): Seq[String] =
    spark.read
      .format("delta")
      .load(table.uri)
      .inputFiles
      .toSeq
      .map(file => lake.relativize(Paths.get(URI.create(file))).toString)

  /**
   * Every file of the log of a table is of forty days ago, as its storage says it: each a
   * millisecond after the one before it in the order that Delta lists them in, which is how
   * they were written. Two of one moment are taken by Delta for a clock that went back, and
   * kept for it (`DeltaErasureContractSpec`).
   */
  private def ages(table: TableLocation): Unit = {
    val log = directoryOf(table).resolve("_delta_log")
    val fortyDaysAgo = Instant.now().minus(40, ChronoUnit.DAYS)
    Using
      .resource(Files.list(log))(_.iterator.asScala.filter(Files.isRegularFile(_)).toVector)
      .filter(_.getFileName.toString.head.isDigit)
      .sortBy(_.getFileName.toString)
      .zipWithIndex
      .foreach { case (file, i) =>
        Files.setLastModifiedTime(file, FileTime.from(fortyDaysAgo.plusMillis(i.toLong)))
      }
  }

  test(
    "the values of a person are in the files and the logs of each table until the person is " +
      "erased and each table vacuumed, and in no file of the lake after that"
  ) {
    val key = MaskKey.of(new Secret("k" * 32)).value
    val ours = orders(
      columns = "email: { pii: email, silver: { mask: hmac } }, amount: { silver: { type: int } }",
      rejected = "0.9"
    )
    toBronze(
      ours,
      "a1.csv",
      s"id,email,amount\n$Erin,$Mail,10\n$Frank,f@example.test,20\n$Erin,$Mail,no number\n"
    )
    ingested(toSilver(ours, key = Some(key)))
    toBronze(ours, "a2.csv", s"id,email,amount\n$Erin,$Mail,11\n$Gina,g@example.test,30\n", later)
    ingested(toSilver(ours, key = Some(key)))
    assertSilverLedger(ours)
    assertLedger(ours)
    val tables = tablesOf(ours)
    val needles = Seq(Erin, Mail, key.token(Mail))
    def under(table: TableLocation): String = lake.relativize(directoryOf(table)).toString

    // The search finds what is there: the files of each table, and the logs of Bronze and of
    // Silver, where a commit says the least and greatest key of each file. The log of what
    // Silver set apart says no value of a record: it keeps statistics of no column of one.
    val before = filesWith(needles)
    tables.foreach { table =>
      withClue(s"${under(table)}: ") {
        liveIn(table).filter(before.contains) should not be empty
        before.exists(_.startsWith(s"${under(table)}/_delta_log/")) shouldBe
          (table != silverQuarantine(ours))
      }
    }
    // Silver has the mask of the value, and not the value.
    rowsIn(silver(ours), "email") should contain(Erin -> key.token(Mail))

    erased(erase(ours, Seq(Erin), maskKey = Some(key))).erased.map(_.rows) shouldBe Seq(1L, 3L, 1L)

    // No file that a table has now has them, and those that it had still do.
    val erasedNow = filesWith(needles)
    tables.foreach(table => liveIn(table).filter(erasedNow.contains) shouldBe empty)
    erasedNow.filterNot(_.contains("/_delta_log/")) should not be empty

    def vacuumAll(): Unit = {
      vacuumed(vacuum(ours, Layer.Silver))
      vacuumed(vacuum(ours, Layer.Bronze))
      vacuumed(vacuum(ours, Layer.Silver, quarantine = true)): Unit
    }
    // A vacuum of each table that comes while it keeps those files, which is a week, ends
    // well and deletes none of them: they have the values still.
    vacuumAll()
    filesWith(needles).filterNot(_.contains("/_delta_log/")) shouldBe
      erasedNow.filterNot(_.contains("/_delta_log/"))

    // Each table keeps a file for seconds now, and is vacuumed after them: no file of data
    // has them, of rows or of change data, and the logs still do.
    tables.foreach(keeps(_))
    val changeData = directoryOf(bronze(ours)).resolve("_change_data")
    eventually("the change data of the erasure is older than its table keeps a file for") {
      Using.resource(Files.list(changeData))(_.iterator.asScala.toVector).forall { file =>
        Files
          .getLastModifiedTime(file)
          .toInstant
          .isBefore(Instant.now().minusMillis(Keeps.toMillis))
      }
    }
    tables.foreach { table =>
      eventually(s"a VACUUM of ${under(table)} would delete what the erasure left") {
        wouldDelete(table) >= 1
      }
    }
    vacuumAll()
    val vacuumedNow = filesWith(needles)
    vacuumedNow.filterNot(_.contains("/_delta_log/")) shouldBe empty
    vacuumedNow should not be empty

    // Each table keeps its log for a day, and what its log has is of forty days ago: the
    // vacuum after that writes a checkpoint, and Delta takes out of the log the commits before
    // the checkpoint of the vacuum before it, which are all that old: those of the batches,
    // which say the least and greatest key of their files.
    tables.foreach { table =>
      spark
        .sql(
          s"ALTER TABLE delta.`${table.uri}` SET TBLPROPERTIES " +
            "('delta.logRetentionDuration' = 'interval 1 days', " +
            s"'delta.deletedFileRetentionDuration' = 'interval ${Keeps.toSeconds} seconds')"
        )
        .collect()
      ages(table)
    }
    DeltaLog.clearCache()
    vacuumAll()

    // What the log of each table has, should a file of one still have them: names, no value.
    def logs: String = tables
      .map { table =>
        val log = directoryOf(table).resolve("_delta_log")
        Using
          .resource(Files.walk(log))(
            _.iterator.asScala
              .filter(Files.isRegularFile(_))
              .map(log.relativize(_).toString)
              .toVector
          )
          .sorted
          .mkString(s"${under(table)}: ", " ", "")
      }
      .mkString("; ")
    withClue(logs)(filesWith(needles) shouldBe empty)
    // And the tables read as they did, with every other row.
    rowsIn(silver(ours)).map(_._1) shouldBe Seq(Frank, Gina)
    rowsIn(bronze(ours)).map(_._1) shouldBe Seq(Frank, Gina)
    setApartOf(ours) shouldBe empty

    // Nor has the control plane them, or the coordination of the commits: no row of any table
    // of the database of either.
    val inTheDatabase = asSuperuser { c =>
      val relations = query(
        c,
        "SELECT quote_ident(table_schema) || '.' || quote_ident(table_name) " +
          "FROM information_schema.tables WHERE table_type = 'BASE TABLE' " +
          "AND table_schema NOT IN ('pg_catalog', 'information_schema') ORDER BY 1"
      ).map(_.head)
      relations should contain("control.ingestion_run")
      relations.filter { relation =>
        needles.exists { needle =>
          query(
            c,
            s"SELECT count(*) FROM $relation t WHERE t::text LIKE ?",
            s"%$needle%"
          ).head.head != "0"
        }
      }
    }
    inTheDatabase shouldBe empty
  }

  /** The files and the directories under the lake whose names have `needle`, by their paths. */
  private def namesWith(needle: String): Seq[String] =
    Using
      .resource(Files.walk(lake))(_.iterator.asScala.map(lake.relativize(_).toString).toVector)
      .filter(_.contains(needle))
      .sorted

  test(
    "a table of Silver that was partitioned by a column of a person has its values in the " +
      "names of its directories until it is partitioned another way, written again, and " +
      "vacuumed: the person can be erased as soon as it is written again"
  ) {
    val key = MaskKey.of(new Secret("k" * 32)).value
    // As a lake of before P12.4 may be: the configuration of now refuses a column that it
    // says is personal as one that partitions a table, so the column says nothing here.
    val was = orders(partitionBy = "[email]")
    toBronze(was, "a1.csv", s"id,email,amount\n$Erin,$Mail,10\n$Frank,f@example.test,20\n")
    ingested(toSilver(was))
    val table = silver(was)
    val inAName = Mail.takeWhile(_ != '@')
    def under: String = lake.relativize(directoryOf(table)).toString
    namesWith(inAName).filter(_.startsWith(under)) should not be empty

    // The column is said to be personal, and masked, and the table partitioned another way:
    // Silver cannot follow, is reset, and its rebuild writes the whole table again.
    val ours = orders(
      id = was.id.value,
      columns = "email: { pii: email, silver: { mask: hmac } }",
      partitionBy = "[_source_id]"
    )
    failed(toSilver(ours, Some(key))).failure shouldBe FailureClass.Permanent
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)
      .resetSilver(
        ours,
        versionOf(ours),
        OperatorRequest.of("ops.oncall", "email partitions the table no longer").value
      ) shouldBe a[OperatorActions.Outcome.Done]
    ingested(toSilver(ours, Some(key)))
    liveIn(table).filter(_.contains(inAName)) shouldBe empty
    namesWith(inAName).filter(_.startsWith(under)) should not be empty

    // From then on the person can be erased, with the files of before still there.
    erased(erase(ours, Seq(Erin), maskKey = Some(key))).erased.map(_.rows) shouldBe Seq(1L, 1L)

    val tables = Seq(silver(ours), bronze(ours))
    tables.foreach(keeps(_))
    tables.foreach { one =>
      eventually("a VACUUM would delete what the rebuild and the erasure left") {
        wouldDelete(one) >= 1
      }
    }
    def vacuumBoth(): Unit = {
      vacuumed(vacuum(ours, Layer.Silver))
      vacuumed(vacuum(ours, Layer.Bronze)): Unit
    }
    def named: Seq[String] = namesWith(inAName).filter(_.startsWith(under))
    // The vacuum that deletes the files of a directory leaves the directory, and its name:
    // Delta takes a directory that it finds with nothing in it, which is at the vacuum after.
    vacuumBoth()
    named.filterNot(name => Files.isDirectory(lake.resolve(name))) shouldBe empty
    vacuumBoth()
    named shouldBe empty

    // And the log, which says the directory of each file of before in the commits that added
    // and removed it: gone as the commits of an erasure go, by the time that the table keeps
    // its log for, at a vacuum.
    tables.foreach { one =>
      spark
        .sql(
          s"ALTER TABLE delta.`${one.uri}` SET TBLPROPERTIES " +
            "('delta.logRetentionDuration' = 'interval 1 days', " +
            s"'delta.deletedFileRetentionDuration' = 'interval ${Keeps.toSeconds} seconds')"
        )
        .collect()
      ages(one)
    }
    DeltaLog.clearCache()
    vacuumBoth()
    filesWith(Seq(Erin, Mail, inAName, key.token(Mail))) shouldBe empty
    namesWith(inAName) shouldBe empty
    rowsIn(silver(ours)).map(_._1) shouldBe Seq(Frank)
  }
}
