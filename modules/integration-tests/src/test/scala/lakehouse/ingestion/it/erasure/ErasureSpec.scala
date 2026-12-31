package lakehouse.ingestion.it.erasure

import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.core.config.{Secret, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{ErasurePoint, FaultPoint, RunEnded}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.control.{LeasedRun, Leases}
import lakehouse.ingestion.engine.erasure.Erasures
import lakehouse.ingestion.engine.silver.MaskKey
import lakehouse.ingestion.engine.vacuum.Vacuums
import lakehouse.ingestion.it.support.{CapturedLogs, Died, TakenAtItsWord}
import lakehouse.ingestion.it.support.ControlPlaneSchema.update
import org.apache.logging.log4j.Level
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The erasure of a person from the tables of a source (ADR-0035; discovery §17, P12.4): which
 * rows it deletes and which it leaves, in Silver, in Bronze and in what Silver set apart; what
 * its commits and its run say of it, and what they do not; what it asks before it deletes; the
 * leases that it holds meanwhile; and what the next run that deletes from a table finds of one
 * that ended without saying what it did. What Delta does with a `MERGE` that deletes is pinned
 * with no code of the engine (`DeltaErasureContractSpec`).
 *
 * The keys of these tests are texts that nothing else writes, so that a test can look for one
 * wherever it should not be.
 */
final class ErasureSpec extends AnyFunSuite with Matchers with LoneElement with ErasureSuite {

  // ---------------------------------------------------------------------------------------------
  // What it deletes, and what its commits and its run say
  // ---------------------------------------------------------------------------------------------

  test(
    "an erasure deletes the rows of a key from Silver, from Bronze and from what Silver set " +
      "apart, in commits that say its run and no key, and its run says what it did"
  ) {
    val ours = threePeople()
    val (ofSilver, ofBronze, apart) = (silver(ours), bronze(ours), silverQuarantine(ours))
    val before = Seq(ofSilver, ofBronze, apart).map(versionAt)

    val ((outcome, ends), heard) = {
      val all = CapturedLogs.everything(Level.ALL)(_.contains(Anna)) {
        CapturedLogs.endsOf(erase(ours, Seq(Anna)))
      }
      (all._1, all._2)
    }
    val done = erased(outcome)

    // The rows of the key are in none of the three, and those of the others in all.
    rowsIn(ofSilver) shouldBe Seq(Bob -> "20", Carl -> "30")
    rowsIn(ofBronze) shouldBe Seq(Bob -> "20", Carl -> "30", Carl -> "none")
    setApartOf(ours).loneElement should include(Carl)
    // One commit in each, after the version that it had, which says its run and that it is of
    // an erasure, and names no batch: Silver first.
    done.erased.map(one => (one.table, one.what, one.rows)) shouldBe Seq(
      (ours.targets.silver.value.table, Erasures.What.Silver, 1L),
      (ours.targets.bronze.table, Erasures.What.Bronze, 3L),
      (Quarantine.table(ours.id, Layer.Silver), Erasures.What.SetApart, 1L)
    )
    Seq(ofSilver, ofBronze, apart).zip(before).zip(done.erased).foreach {
      case ((table, version), one) =>
        commitsOf(table).last shouldBe ((version + 1, "MERGE", saidOfItsCommits(done.run, ours)))
        (one.deleted.delete.value.version, one.deleted.purge) shouldBe ((version + 1, None))
        // A checkpoint of the table at the version of its commit, for its log to be cleaned by.
        hasACheckpointAt(table, version + 1) shouldBe true
        // No line that the run wrote in the log of the table has the key.
        withClue(table.uri)(writtenAfter(table, version).filter(_.contains(Anna)) shouldBe empty)
    }
    // Nor does a line of any logger, at any level.
    heard.kept.map(line => line.logger -> line.message.take(200)) shouldBe empty
    done.message should (include("erased 1 key") and not include Anna)

    // Its run is an action of an operator on the source, and says how many keys and no key.
    val record = runOf(done.run)
    (record.status, record.start.kind, record.start.layer, record.batch) shouldBe
      ((RunStatus.Succeeded, RunKind.Erase, Layer.Bronze, None))
    record.start.request.value shouldBe request
    record.start.erases.value shouldBe Erasure(keys = 1, keepsRejectedMillis = Week)
    // What it looked at and did in each table.
    val said = deletionsOf(done.run).sortBy(_.deletion.table.value)
    said.map(_.deletion).toSet shouldBe Seq(ofSilver, ofBronze, apart)
      .zip(before)
      .zip(done.erased)
      .map { case ((table, version), one) =>
        Deletion(one.table, leaseOf(table), version, Week, Month, deletionVectors = false)
      }
      .toSet
    said.map(_.result.value).foreach { result =>
      (result.foundBy, result.lookedFrom) shouldBe ((None, None))
    }
    said.flatMap(_.result.value.deleted.delete.map(_.rows)).sum shouldBe 5L
    // Every lease is given up, and its log ends with how it ended.
    Seq(ofSilver, ofBronze, apart).map(holderOf) shouldBe Seq(None, None, None)
    (holderOf(ours), holderOfSilver(ours)) shouldBe ((None, None))
    ends shouldBe Seq(
      done.run.toString -> Map(RunEnded.Outcome -> "success", RunEnded.Status -> "SUCCEEDED")
    )

    // The source goes on: what comes next is written, and nothing of the key comes back.
    toBronze(ours, "a3.csv", s"id,amount\n$Bob,21\n", laterStill)
    ingested(toSilver(ours))
    rowsIn(ofSilver) shouldBe Seq(Bob -> "21", Carl -> "30")
    // And one after it finds no row of the key, and commits nothing: with the states of the
    // batch that came since saved, which is the one commit that it would make
    // (`StatesSavedByAnErasureSpec`).
    Layer.All.foreach(stateSaved(ours, _))
    val versions = Seq(ofSilver, ofBronze, apart).map(versionAt)
    val again = erased(erase(ours, Seq(Anna)))
    again.erased.map(_.deleted) shouldBe Seq.fill(3)(Deleted.Nothing)
    Seq(ofSilver, ofBronze, apart).map(versionAt) shouldBe versions
    runOf(again.run).status shouldBe RunStatus.Succeeded
  }

  test("an erasure of several keys deletes the rows of each, and of no other") {
    val ours = threePeople()

    val done = erased(erase(ours, Seq(Carl, Anna, "nobody-000000", Carl)))

    rowsIn(silver(ours)) shouldBe Seq(Bob -> "20")
    rowsIn(bronze(ours)) shouldBe Seq(Bob -> "20")
    setApartOf(ours) shouldBe empty
    done.erased.map(_.rows) shouldBe Seq(2L, 5L, 2L)
    // Each key once, however many times it was given.
    runOf(done.run).start.erases.value.keys shouldBe 3L
  }

  test("a key is that of a row of Bronze where Silver reads both as one value") {
    // Bronze has the key as the file wrote it, and Silver reads it as a whole number.
    val ours = orders(columns = "id: { silver: { type: long } }")
    toBronze(ours, "a1.csv", "id,amount\n 730019,10\n730019 ,11\n730020,20\n")
    ingested(toSilver(ours))
    rowsIn(bronze(ours)).map(_._1) shouldBe Seq(" 730019", "730019 ", "730020")

    val done = erased(erase(ours, Seq("730019")))

    rowsIn(bronze(ours)).map(_._1) shouldBe Seq("730020")
    rowsIn(silver(ours)).map(_._1) shouldBe Seq("730020")
    // Silver set nothing apart of the source: it has no such table.
    done.erased.map(_.rows) shouldBe Seq(1L, 2L)
  }

  test("a key that Silver masks is told in Silver by its mask, with the key of the run") {
    val key = MaskKey.of(new Secret("k" * 32)).value
    val ours = orders(columns = "id: { pii: customer_id, silver: { mask: hmac } }")
    toBronze(ours, "a1.csv", s"id,amount\n$Anna,10\n$Bob,20\n")
    ingested(toSilver(ours, key = Some(key)))
    rowsIn(silver(ours)).map(_._1) should contain(key.token(Anna))

    val done = erased(erase(ours, Seq(Anna), maskKey = Some(key)))

    rowsIn(silver(ours)).map(_._1) shouldBe Seq(key.token(Bob))
    rowsIn(bronze(ours)).map(_._1) shouldBe Seq(Bob)
    done.erased.map(_.rows) shouldBe Seq(1L, 1L)

    // With another key than the one that masked its rows, it deletes nothing, and says why.
    val another = MaskKey.of(new Secret("z" * 32)).value
    val refused = notErased(erase(ours, Seq(Bob), maskKey = Some(another)))
    refused.failure shouldBe FailureClass.Permanent
    refused.message should (include("masked with another key") and include("reset-state"))
    rowsIn(bronze(ours)).map(_._1) shouldBe Seq(Bob)

    // Its dry run is refused as it is: with another key it would find no row of the key in
    // Silver, and say that the person has none there.
    val keys = Erasures.Keys.of(ours, Seq(Seq(Bob))).value
    val wouldNot = the[RunFailedException] thrownBy
      erasuresOn().wouldErase(ours, versionOf(ours), keys, Some(another))
    wouldNot.failure shouldBe FailureClass.Permanent
    wouldNot.getMessage should (include("masked with another key") and
      include("reset-state") and include("Nothing was deleted"))
    // And with none, where Silver was written with one.
    (the[RunFailedException] thrownBy
      erasuresOn().wouldErase(ours, versionOf(ours), keys, None)).getMessage should
      include("masked with another key")
    // With the key that masked them, it says the rows that there are.
    erasuresOn().wouldErase(ours, versionOf(ours), keys, Some(key)).tables.map(_._3) shouldBe
      Seq(1L, 1L)
  }

  test("an erasure of a source with no table of Silver deletes from Bronze alone") {
    val ours = fileSource()
    val keyed = ours.copy(keys = orders().keys)
    toBronze(keyed, "a1.csv", s"id,amount\n$Anna,10\n$Bob,20\n")

    val done = erased(erase(keyed, Seq(Anna)))

    rowsIn(bronze(keyed)) shouldBe Seq(Bob -> "20")
    done.erased.map(one => one.what -> one.rows) shouldBe Seq(Erasures.What.Bronze -> 1L)
    done.swept shouldBe None
    deletionsOf(done.run).loneElement.result.value.deleted.delete.value.rows shouldBe 1L
  }

  test("an erasure of a source with no table yet deletes nothing, and ends well") {
    val ours = orders()

    val done = erased(erase(ours, Seq(Anna)))

    done.erased shouldBe empty
    done.message should include("has no table yet")
    (runOf(done.run).status, deletionsOf(done.run)) shouldBe ((RunStatus.Succeeded, Nil))
  }

  test("the keys of an erasure are refused by their place, and never said") {
    val ours = orders(keys = "id, line")
    Erasures.Keys.of(ours, Seq(Seq(Anna, "1"), Seq(Anna))).left.value should
      (include("the key 2 has 1 values") and not include Anna)
    Erasures.Keys.of(ours, Seq(Seq(Anna, ""))).left.value should
      (include("the key 1 has no value") and not include Anna)
    Erasures.Keys.of(ours, Nil).left.value should include("no key was given")
    Erasures.Keys.of(fileSource(), Seq(Seq(Anna))).left.value should include("has no key")
    Erasures.Keys.of(ours, Seq(Seq(Anna, "1"))).value.toString should
      (include("1 keys") and not include Anna)
  }

  // ---------------------------------------------------------------------------------------------
  // What it asks before it deletes
  // ---------------------------------------------------------------------------------------------

  test("an erasure deletes nothing while a batch of its source is planned, and says what to run") {
    val ours = threePeople()
    toBronze(ours, "a3.csv", s"id,amount\n$Anna,12\n", laterStill)
    // A run into Silver that dies with its batch planned: it has read the rows of the key.
    dies(ours, FaultPoint.AfterPlan)
    runsOut(silverKey(ours))
    val versions = Seq(silver(ours), bronze(ours)).map(versionAt)

    val refused = notErased(erase(ours, Seq(Anna)))

    refused.failure shouldBe FailureClass.Transient
    // The batch is of the sequence of Silver, and so are the two commands that it says.
    refused.message should (include("is planned and not committed") and
      include(s"(run --source ${ours.id} --layer silver)") and
      include regex s"\\(abandon-batch --source ${ours.id} --batch \\d+ --reason <text> --layer silver\\)" and
      // A run does nothing for a source that is disabled, and an erasure goes on for one.
      include(
        s"Where ${ours.id} is disabled (enabled: false), it is enabled first: a run of it " +
          "does nothing while it is"
      ) and
      not include Anna)
    Seq(silver(ours), bronze(ours)).map(versionAt) shouldBe versions
    (runOf(refused.run).status, deletionsOf(refused.run)) shouldBe ((RunStatus.Failed, Nil))
    (holderOf(ours), holderOfSilver(ours), holderOf(bronze(ours))) shouldBe ((None, None, None))

    // The run of the source finishes its batch, and the erasure then deletes what it wrote.
    ingested(toSilver(ours))
    rowsIn(silver(ours)) should contain(Anna -> "12")
    erased(erase(ours, Seq(Anna))).erased.map(_.rows) shouldBe Seq(1L, 4L, 1L)
    rowsIn(silver(ours)).map(_._1) shouldBe Seq(Bob, Carl)
  }

  test("an erasure deletes nothing while Silver has not every row that Bronze has of its source") {
    val ours = threePeople()
    toBronze(ours, "a3.csv", s"id,amount\n$Anna,12\n", laterStill)
    val versions = Seq(silver(ours), bronze(ours)).map(versionAt)

    val refused = notErased(erase(ours, Seq(Anna)))

    refused.failure shouldBe FailureClass.Transient
    refused.message should (include("is behind Bronze") and include("1 row of the source") and
      include(s"(run --source ${ours.id} --layer silver)") and
      // An erasure goes on for a source that is disabled, and the run that it asks for does not.
      include(
        s"with the same keys. Where ${ours.id} is disabled (enabled: false), it is enabled " +
          "first: a run of it does nothing while it is"
      ))
    Seq(silver(ours), bronze(ours)).map(versionAt) shouldBe versions

    ingested(toSilver(ours))
    erased(erase(ours, Seq(Anna))).erased.map(_.rows) shouldBe Seq(1L, 4L, 1L)
    // What the erasure committed in Bronze is nothing that Silver is behind by: a second
    // erasure asks for no run of the source between them.
    erased(erase(ours, Seq(Bob))).erased.map(_.rows) shouldBe Seq(1L, 1L, 0L)
    // And the run of the source after them reads what they committed as no row of its own.
    toBronze(ours, "a4.csv", s"id,amount\n$Carl,31\n", laterStill.plusSeconds(60))
    ingested(toSilver(ours))
    rowsIn(silver(ours)) shouldBe Seq(Carl -> "31")
  }

  test("an erasure deletes nothing from a source whose sequence of Silver has no state") {
    val ours = orders()
    toBronze(ours, "a1.csv", s"id,amount\n$Anna,10\n")

    val refused = notErased(erase(ours, Seq(Anna)))

    refused.failure shouldBe FailureClass.Transient
    refused.message should (include("has no state") and include(s"run --source ${ours.id}"))
    rowsIn(bronze(ours)) shouldBe Seq(Anna -> "10")
  }

  test("an erasure is held to the configuration that the rows of its source were written under") {
    val ours = threePeople()
    val versions = Seq(silver(ours), bronze(ours)).map(versionAt)
    def refusedWith(other: Source, key: Option[MaskKey] = None): String = {
      val refused = notErased(erase(other, Seq(Anna), maskKey = key))
      refused.failure shouldBe FailureClass.Permanent
      refused.message should (include("This run deleted nothing") and not include Anna)
      Seq(silver(ours), bronze(ours)).map(versionAt) shouldBe versions
      (holderOf(ours), holderOfSilver(ours), holderOf(bronze(ours))) shouldBe ((None, None, None))
      refused.message
    }

    // The key is masked now, and was not: masked, it is the key of no row that Silver has.
    val masked = orders(
      ours.id.value,
      columns = "amount: { silver: { type: int } }, id: { silver: { mask: hmac } }",
      rejected = "0.9"
    )
    refusedWith(masked, Some(MaskKey.of(new Secret("k" * 32)).value)) should
      (include("changed in a way that what was ingested of it cannot follow") and
        include("columns.id.silver.mask") and include("control.config_snapshot") and
        include(s"reset-state --source ${ours.id} --layer silver"))
    // The table of Bronze is another: there would be nothing there to delete.
    val moved = orders(
      ours.id.value,
      columns = "amount: { silver: { type: int } }",
      rejected = "0.9",
      bronzeTable = Some(s"bronze/moved/${ours.id.value.replace('.', '_')}")
    )
    refusedWith(moved) should (include("targets.bronze.table") and include("give the erasure"))
    // No table of Silver is named, and the source has rows in one.
    val bronzeAlone = ours.copy(targets = ours.targets.copy(silver = None))
    refusedWith(bronzeAlone) should include("names no table of Silver (targets.silver)")

    // With the configuration that wrote them, the rows are deleted.
    erased(erase(ours, Seq(Anna))).erased.map(_.rows) shouldBe Seq(1L, 3L, 1L)
  }

  test("a key that is no value of its column is refused by its place, and nothing is deleted") {
    // The key is a number in Bronze, as its files wrote it.
    val ours = orders(format = "parquet")
    dropParquet(
      ours,
      "a1.parquet",
      spark.sql("SELECT * FROM VALUES (730019, '10'), (730020, '20') AS t(id, amount)")
    )
    ingested(launch(ours, service(at = later)))
    ingested(toSilver(ours))
    val versions = Seq(silver(ours), bronze(ours)).map(versionAt)

    val refused = notErased(erase(ours, Seq("730019", Anna, "730019", "2026-03-05")))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should (include("the key 2 is no value of the column id") and
      include("neither is 1 more") and include("This run deleted nothing") and not include Anna)
    Seq(silver(ours), bronze(ours)).map(versionAt) shouldBe versions

    erased(erase(ours, Seq("730019"))).erased.map(_.rows) shouldBe Seq(1L, 1L)
    rowsIn(bronze(ours)).map(_._1) shouldBe Seq("730020")
  }

  test(
    "a key that is not written exactly as a value of its column is refused by its place, and " +
      "the row of no other key is deleted"
  ) {
    // The key is a decimal in Bronze, as its files wrote it: a text with more digits than the
    // column keeps is read as the value that it rounds to, which is the key of another row.
    val ours = orders(format = "parquet")
    dropParquet(
      ours,
      "a1.parquet",
      spark.sql(
        "SELECT * FROM VALUES (CAST(12.35 AS decimal(12,2)), '10'), " +
          "(CAST(12.50 AS decimal(12,2)), '20'), (CAST(7.00 AS decimal(12,2)), '30') AS t(id, amount)"
      )
    )
    ingested(launch(ours, service(at = later)))
    ingested(toSilver(ours))
    val versions = Seq(silver(ours), bronze(ours)).map(versionAt)

    val refused = notErased(erase(ours, Seq("12.50", "12.345", "12.3549")))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should (include(
      "the key 2 is not written exactly as a value of the column id (decimal(12,2))"
    ) and include("neither is 1 more") and include("This run deleted nothing") and
      not include "12.345")
    Seq(silver(ours), bronze(ours)).map(versionAt) shouldBe versions
    rowsIn(bronze(ours)).map(_._1) shouldBe Seq("12.35", "12.50", "7.00")

    // The same number written another way is the value of its row, and no other.
    erased(erase(ours, Seq("12.5", "7", "12.350"))).erased.map(_.rows) shouldBe Seq(3L, 3L)
    rowsIn(bronze(ours)) shouldBe empty
  }

  test("a date that is a year alone, or a day with more after it, is the key of no row") {
    val ours = orders(format = "parquet")
    dropParquet(
      ours,
      "a1.parquet",
      spark.sql(
        "SELECT * FROM VALUES (DATE'2026-01-01', '10'), (DATE'2026-03-05', '20') AS t(id, amount)"
      )
    )
    ingested(launch(ours, service(at = later)))
    ingested(toSilver(ours))
    val versions = Seq(silver(ours), bronze(ours)).map(versionAt)

    Seq("2026", "2026-03", "2026-3-5", "2026-03-05 and more", "2026-03-05T10:00:00").foreach {
      written =>
        val refused = notErased(erase(ours, Seq(written)))
        withClue(s"$written: ") {
          refused.failure shouldBe FailureClass.Permanent
          refused.message should include(
            "the key 1 is not written exactly as a value of the column id (date)"
          )
        }
    }
    Seq(silver(ours), bronze(ours)).map(versionAt) shouldBe versions

    erased(erase(ours, Seq("2026-03-05"))).erased.map(_.rows) shouldBe Seq(1L, 1L)
    rowsIn(bronze(ours)).map(_._1) shouldBe Seq("2026-01-01")
  }

  test(
    "a key that Silver would round to the key of another row is refused, where Bronze has " +
      "it as text"
  ) {
    val ours = orders(columns = """id: { silver: { type: "decimal(12,2)" } }""")
    toBronze(ours, "a1.csv", "id,amount\n12.35,10\n12.50,20\n")
    ingested(toSilver(ours))
    val versions = Seq(silver(ours), bronze(ours)).map(versionAt)

    val refused = notErased(erase(ours, Seq("12.345")))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should (include(
      "the key 1 is not written exactly as a value of the column id (decimal(12,2))"
    ) and include("as Silver types it") and not include "12.345")
    Seq(silver(ours), bronze(ours)).map(versionAt) shouldBe versions

    // The same number written another way is the key of the row that Silver reads as it.
    erased(erase(ours, Seq("12.5"))).erased.map(_.rows) shouldBe Seq(1L, 1L)
    rowsIn(bronze(ours)).map(_._1) shouldBe Seq("12.35")
  }

  test("an erasure says how many of its keys Silver cannot type, which are of no row there") {
    val ours = orders(columns = "id: { silver: { type: long } }", rejected = "0.9")
    toBronze(ours, "a1.csv", s"id,amount\n730019,10\n$Anna,20\n")
    ingested(toSilver(ours))
    setApartOf(ours).loneElement should include(Anna)

    val done = erased(erase(ours, Seq(Anna, "730019")))

    done.notOfSilver shouldBe 1L
    done.erased.map(_.rows) shouldBe Seq(1L, 2L, 1L)
    done.message should (include("1 of the keys is no value of the key as Silver types it") and
      not include Anna)
  }

  test("an erasure leaves no file in a staging with no table, however lately it was written") {
    val ours = threePeople()
    // What the first staged write of a run that died left, before its commit: rows of a batch.
    val staging = directoryOf(locator.locate(Staging.table(ours.id, Layer.Silver)))
    Files.createDirectories(staging)
    val left = Files.write(staging.resolve("part-00000-left.snappy.parquet"), Anna.getBytes)
    // Written a moment less than the time of a lease ago: a sweep keeps it.
    Files.setLastModifiedTime(
      left,
      java.nio.file.attribute.FileTime.fromMillis(
        System.currentTimeMillis() - timing.ttl.toMillis + 4000
      )
    )

    val done = erased(erase(ours, Seq(Bob)))

    Files.exists(left) shouldBe false
    done.swept shouldBe Some(1L)
  }

  test("an erasure warns of a table that does not clean its log") {
    val ours = threePeople()
    spark.sql(
      s"ALTER TABLE delta.`${bronze(ours).uri}` " +
        "SET TBLPROPERTIES ('delta.enableExpiredLogCleanup' = 'false')"
    ): Unit

    val (done, logged) =
      CapturedLogs.under(classOf[Erasures].getName, Level.WARN)(erased(erase(ours, Seq(Anna))))

    done.erased.map(_.rows) shouldBe Seq(1L, 3L, 1L)
    logged.map(_.message).filter(_.contains("does not clean its log")).loneElement should
      (include(ours.targets.bronze.table.toString) and include("delta.enableExpiredLogCleanup"))
  }

  // ---------------------------------------------------------------------------------------------
  // The vacuum that comes after it
  // ---------------------------------------------------------------------------------------------

  test(
    "a table that still keeps what an erasure took away is vacuumed: its vacuum deletes " +
      "nothing, leaves the change data of the erasure in its directory, and looks at the log"
  ) {
    val ours = threePeople()
    erased(erase(ours, Seq(Anna))).erased.map(_.rows) shouldBe Seq(1L, 3L, 1L)
    val table = bronze(ours)
    // The rows that the erasure took out of Bronze, as change data: in a directory that no
    // file of the table is in, and that a VACUUM counts and cannot delete while the table
    // keeps them, which is a week (`DeltaVacuumContractSpec`).
    val changeData = directoryOf(table).resolve("_change_data")
    def inIt: Seq[String] = Using.resource(Files.list(changeData)) {
      _.iterator.asScala.map(_.getFileName.toString).filter(_.endsWith(".parquet")).toSeq.sorted
    }
    val written = inIt
    written should not be empty
    wouldDelete(table) shouldBe 1
    val files = dataFilesIn(table)

    val done = vacuumed(vacuum(ours, Layer.Bronze))

    // It ends well, with what Delta says of it: one that it was to delete, and none deleted.
    val did = done.vacuum.value
    (did.start.value.filesToDelete, did.end.value.filesDeleted, did.end.value.completed) shouldBe
      ((1L, 0L, true))
    runOf(done.run).status shouldBe RunStatus.Succeeded
    runOf(done.run).vacuum.value shouldBe did
    done.message should include("found nothing to delete")
    done.message should include(
      "1 directory that Delta counted among what it was to delete is still there: it holds"
    )
    done.message should not include "_change_data"
    inIt shouldBe written
    dataFilesIn(table) shouldBe files
    // And it does what a vacuum does to the log: a checkpoint of the version of its last
    // commit, and the temporary files of the commits of the table collected.
    val left = did.log.value
    left.checkpoint shouldBe versionAt(table)
    left.tempsRemoved should be > 0L
    Files.exists(
      directoryOf(table)
        .resolve("_delta_log")
        .resolve(f"${left.checkpoint}%020d.checkpoint.parquet")
    ) shouldBe true

    // So does every vacuum of it for as long as the table keeps those files, and those of the
    // two other tables that the erasure deleted from, which have no change data.
    vacuumed(vacuum(ours, Layer.Bronze)).vacuum.value.end.value.filesDeleted shouldBe 0
    vacuumed(vacuum(ours, Layer.Silver)).vacuum.value.filesLeft shouldBe None
    vacuumed(vacuum(ours, Layer.Silver, quarantine = true)).vacuum.value.filesLeft shouldBe None
    rowsIn(bronze(ours)) shouldBe Seq(Bob -> "20", Carl -> "30", Carl -> "none")
    rowsIn(silver(ours)) shouldBe Seq(Bob -> "20", Carl -> "30")
  }

  // ---------------------------------------------------------------------------------------------
  // The leases that it holds
  // ---------------------------------------------------------------------------------------------

  test("an erasure holds the lease of every sequence and of every table of its source") {
    val ours = threePeople()
    val tables = Seq(silver(ours), bronze(ours), silverQuarantine(ours))
    var held = Seq.empty[Option[RunId]]
    var others = Seq.empty[LeasedRun.TableHolder]
    var skipped = Seq.empty[RunStatus]
    val hooks = erasingAt(ErasurePoint.BeforeItsDeletes) { run =>
      held = tables.map(holderOf) ++ Seq(holderOf(ours), holderOfSilver(ours))
      // A compaction and a vacuum of each of its tables are recorded as skipped, and say what
      // holds the table.
      val compaction =
        elsewhere(session => compactionsOn(session).compact(ours, versionOf(ours), Layer.Silver))
      val vacuum =
        elsewhere(session => vacuumsOn(session).vacuum(ours, versionOf(ours), Layer.Bronze))
      others = Seq(
        compaction match {
          case one: Compactions.Outcome.Skipped => one.holderIs
          case other => fail(s"a compaction was not skipped: $other")
        },
        vacuum match {
          case one: Vacuums.Outcome.Skipped => one.holderIs
          case other => fail(s"a vacuum was not skipped: $other")
        }
      )
      // And so are a run of the source into Bronze, one into Silver, and another erasure.
      // Each run of the source says that what holds its lease is an erasure, and no
      // compaction.
      def forAnErasure(outcome: lakehouse.ingestion.engine.IngestionService.Outcome): RunId =
        outcome match {
          case lakehouse.ingestion.engine.IngestionService.Outcome
                .Skipped(skipped, holder, _, false, None, true) =>
            holder shouldBe run.id
            skipped
          case other => fail(s"a run of the source was not skipped for an erasure: $other")
        }
      skipped = Seq(
        runOf(forAnErasure(elsewhere(session => launch(ours, serviceOn(session))))).status,
        runOf(forAnErasure(silverElsewhere(ours))).status,
        elsewhere(session =>
          erasuresOn(session).erase(
            ours,
            versionOf(ours),
            request,
            Erasures.Keys.of(ours, Seq(Seq(Bob))).value,
            Nil,
            None
          )
        ) match {
          case one: Erasures.Outcome.Skipped =>
            one.holder shouldBe run.id
            runOf(one.run).status
          case other => fail(s"an erasure was not skipped: $other")
        }
      )
    }

    val done = erased(erase(ours, Seq(Anna), hooks = hooks))

    held shouldBe Seq.fill(5)(Some(done.run))
    others shouldBe Seq.fill(2)(LeasedRun.TableHolder.Erasure)
    skipped shouldBe Seq.fill(3)(RunStatus.SkippedLocked)
    rowsIn(silver(ours)).map(_._1) shouldBe Seq(Bob, Carl)
  }

  test("an erasure is skipped for a compaction of one of its tables, and takes no lease") {
    val ours = threePeople()
    val table = silver(ours)
    val compacting = LeasedRun
      .open(
        database,
        starting(ours, Layer.Silver).copy(
          kind = RunKind.Compact,
          compacts = Some(CompactedTable(ours.targets.silver.value.table, leaseOf(table)))
        ),
        versionOf(ours),
        timing,
        TakenAtItsWord
      )
      .value
    val epochs = Seq(leaseOf(bronze(ours)), LeaseKey.of(ours.id, Layer.Bronze)).map(epochOf)
    try
      erase(ours, Seq(Anna)) match {
        case skipped: Erasures.Outcome.Skipped =>
          (skipped.holder, skipped.holderIs, skipped.table, skipped.lease) shouldBe ((
            compacting.start.id,
            Some(LeasedRun.TableHolder.Compaction),
            Some(ours.targets.silver.value.table),
            leaseOf(table)
          ))
          val record = runOf(skipped.run)
          (record.status, record.skippedFor) shouldBe
            ((RunStatus.SkippedLocked, Some(compacting.start.id)))
        case other => fail(s"an erasure was not skipped: $other")
      }
    finally compacting.finish(RunEnd.Succeeded()): Unit
    // It took none of its leases: not that of another of its tables, nor its own.
    Seq(leaseOf(bronze(ours)), LeaseKey.of(ours.id, Layer.Bronze)).map(epochOf) shouldBe epochs
    (holderOf(bronze(ours)), holderOf(ours)) shouldBe ((None, None))
    rowsIn(silver(ours)).map(_._1) should contain(Anna)
  }

  test("an erasure waits for a run of its source into Silver to end, and deletes after it") {
    val ours = threePeople()
    val running = inFlight(ours)
    val erasing = meanwhile { session =>
      erasuresOn(session, waits = 60.seconds).erase(
        ours,
        versionOf(ours),
        request,
        Erasures.Keys.of(ours, Seq(Seq(Anna))).value,
        Nil,
        None
      )
    }
    // It marks the lease, and a run that asks for it meanwhile is skipped for the erasure.
    eventually("the erasure waits for the lease of Silver") {
      database.run(Leases.find(_, silverKey(ours))).flatMap(_.awaited).nonEmpty
    }
    rowsIn(silver(ours)).map(_._1) should contain(Anna)
    running.finish(RunEnd.Succeeded()) shouldBe true

    val done = erased(scala.concurrent.Await.result(erasing, 2.minutes))

    done.erased.map(_.rows) shouldBe Seq(1L, 3L, 1L)
    (
      holderOfSilver(ours),
      database.run(Leases.find(_, silverKey(ours))).flatMap(_.awaited)
    ) shouldBe
      ((None, None))
  }

  test("an erasure that does not come to hold a lease in time deletes nothing, and gives up all") {
    val ours = threePeople()
    val running = inFlight(ours)
    val versions = Seq(silver(ours), bronze(ours)).map(versionAt)
    try {
      val refused = notErased(erase(ours, Seq(Anna)))

      refused.failure shouldBe FailureClass.Transient
      refused.message should (include("did not come to hold the leases") and
        include(running.start.id.toString) and include("deleted nothing"))
      Seq(silver(ours), bronze(ours)).map(versionAt) shouldBe versions
      // Its mark is taken away, and its other leases are given up: the run goes on.
      database.run(Leases.find(_, silverKey(ours))).flatMap(_.awaited) shouldBe None
      (holderOf(ours), holderOf(bronze(ours)), holderOf(silver(ours))) shouldBe ((None, None, None))
      holderOfSilver(ours) shouldBe Some(running.start.id)
      (runOf(refused.run).status, deletionsOf(refused.run)) shouldBe ((RunStatus.Failed, Nil))
    } finally running.finish(RunEnd.Succeeded()): Unit
  }

  test(
    "an erasure of a source that shares its tables deletes its own rows alone, under the " +
      "leases of the other source"
  ) {
    val table = Some(s"silver/shared/${newSourceId().value.replace('.', '_')}")
    val ours = threePeople(silverTable = table)
    val theirs = orders(
      columns = "amount: { silver: { type: int } }",
      rejected = "0.9",
      silverTable = table
    )
    // The same key, of another source: another person, as far as this erasure is told.
    toBronze(theirs, "b1.csv", s"id,amount\n$Anna,77\n")
    ingested(toSilver(theirs, others = Seq(ours.id)))
    val before = epochOf(silverKey(theirs))
    var held = Option.empty[RunId]
    val hooks = erasingAt(ErasurePoint.BeforeItsDeletes)(_ => held = holderOfSilver(theirs))

    val done = erased(erase(ours, Seq(Anna), hooks = hooks, sharing = Seq(ours, theirs)))

    held shouldBe Some(done.run)
    (holderOfSilver(theirs), epochOf(silverKey(theirs))) shouldBe ((None, before + 1))
    spark.read
      .format("delta")
      .load(silver(ours).uri)
      .select("_source_id", "id")
      .collect()
      .map(row => row.getString(0) -> row.getString(1))
      .toSeq
      .sorted shouldBe Seq(
      ours.id.value -> Bob,
      ours.id.value -> Carl,
      theirs.id.value -> Anna
    ).sorted
    rowsIn(bronze(theirs)) shouldBe Seq(Anna -> "77")
    done.erased.map(_.rows) shouldBe Seq(1L, 3L, 1L)
    // And the other source goes on.
    toBronze(theirs, "b2.csv", s"id,amount\n$Bob,78\n", later)
    ingested(toSilver(theirs, others = Seq(ours.id)))
  }

  test(
    "an erasure of a source that shares its table of Bronze deletes its own rows alone, under " +
      "the leases of the other source and of the backfills that are open"
  ) {
    val shared = Some(s"bronze/shared/${newSourceId().value.replace('.', '_')}")
    val ours = orders(bronzeTable = shared)
    val theirs = orders(bronzeTable = shared)
    toBronze(ours, "a1.csv", s"id,amount\n$Anna,10\n$Bob,20\n")
    toBronze(theirs, "b1.csv", s"id,amount\n$Anna,77\n")
    ingested(toSilver(ours))
    ingested(toSilver(theirs))
    // A backfill of each, open: a sequence of its own, which writes the table of Bronze.
    val backfills = Seq(ours, theirs).map { of =>
      val run = LeasedRun
        .open(
          database,
          starting(of, Layer.Bronze).copy(
            kind = RunKind.Backfill,
            request = Some(request),
            backfill = Some(BackfillId.parse("history-2024").value)
          ),
          versionOf(of),
          timing,
          TakenAtItsWord
        )
        .value
      val from = java.time.Instant.parse("2024-01-01T00:00:00Z")
      val created = run.backfill(from, from.plusSeconds(86400L * 30), 7.days) match {
        case LeasedRun.Backfill.Created(record) => record.leaseKey
        case other => fail(s"the backfill was there: $other")
      }
      run.finish(RunEnd.Succeeded()) shouldBe true
      created
    }
    val others =
      Seq(LeaseKey.of(theirs.id, Layer.Bronze), silverKey(ours)) ++ backfills
    val before = others.map(epochOf)
    var held = Seq.empty[Option[RunId]]
    val hooks = erasingAt(ErasurePoint.BeforeItsDeletes) { _ =>
      held = others.map(key => database.run(Leases.find(_, key)).flatMap(_.holder).map(_.run))
    }

    val done = erased(erase(ours, Seq(Anna), hooks = hooks, sharing = Seq(theirs, ours)))

    held shouldBe Seq.fill(4)(Some(done.run))
    others.map(key => database.run(Leases.find(_, key)).flatMap(_.holder)) shouldBe
      Seq.fill(4)(None)
    others.map(epochOf) shouldBe before.map(_ + 1)
    // The lease of the runs of the other source into Silver is none of them: it writes no
    // table that the erasure deletes from.
    epochOf(silverKey(theirs)) shouldBe 1L
    spark.read
      .format("delta")
      .load(bronze(ours).uri)
      .select("_source_id", "id")
      .collect()
      .map(row => row.getString(0) -> row.getString(1))
      .toSeq
      .sorted shouldBe Seq(ours.id.value -> Bob, theirs.id.value -> Anna).sorted
    rowsIn(silver(ours)) shouldBe Seq(Bob -> "20")
    rowsIn(silver(theirs)) shouldBe Seq(Anna -> "77")
    done.erased.map(_.rows) shouldBe Seq(1L, 1L)
    // And the other source goes on, into Bronze and into Silver: what the erasure committed
    // in the table of both is no row of it.
    toBronze(theirs, "b2.csv", s"id,amount\n$Bob,78\n", later)
    ingested(toSilver(theirs))
    rowsIn(silver(theirs)) shouldBe Seq(Anna -> "77", Bob -> "78")
    assertSilverLedger(theirs)
  }

  /** The start of a run of a backfill of a source, which its first run creates. */
  private def ofABackfill(of: Source, id: String): RunStart =
    starting(of, Layer.Bronze).copy(
      kind = RunKind.Backfill,
      request = Some(request),
      backfill = Some(BackfillId.parse(id).value)
    )

  test(
    "a backfill is not started while an erasure holds the lease of its source: its run is " +
      "skipped for the erasure, and starts once the erasure has ended"
  ) {
    val ours = threePeople()
    val start = ofABackfill(ours, "history-2023")
    var skipped = Option.empty[LeasedRun.Skipped]

    val done = erased(
      erase(
        ours,
        Seq(Anna),
        erasingAt(ErasurePoint.BeforeItsDeletes) { _ =>
          skipped =
            LeasedRun.open(database, start, versionOf(ours), timing, TakenAtItsWord).left.toOption
        }
      )
    )

    // It was skipped for the lease of its source, which the erasure held, and took none.
    val was = skipped.value
    (was.holder, was.erases, was.awaited, was.lease) shouldBe
      ((done.run, true, false, Some(LeaseKey.of(ours.id, Layer.Bronze))))
    runOf(start.id).status shouldBe RunStatus.SkippedLocked
    database.run(Leases.find(_, start.leaseKey)).flatMap(_.holder) shouldBe None
    done.erased.map(_.rows) shouldBe Seq(1L, 3L, 1L)

    // With no erasure, it starts.
    val again = ofABackfill(ours, "history-2023")
    val run = LeasedRun.open(database, again, versionOf(ours), timing, TakenAtItsWord).value
    run.finish(RunEnd.Succeeded()) shouldBe true
  }

  test(
    "an erasure waits for the run of a backfill that has not been created yet, and deletes " +
      "nothing while that run is in flight"
  ) {
    val ours = threePeople()
    val versions = tablesOf(ours).map(versionAt)
    // The first run of a backfill, with its lease and before it creates the backfill: the
    // control plane has no backfill of the source, and a run of one in flight.
    val start = ofABackfill(ours, "history-2022")
    val first = LeasedRun.open(database, start, versionOf(ours), timing, TakenAtItsWord).value
    try {
      val refused = notErased(erase(ours, Seq(Anna)))

      refused.failure shouldBe FailureClass.Transient
      refused.message should (include("did not come to hold the leases") and
        include(start.leaseKey.value) and include(start.id.toString) and
        include("deleted nothing"))
      tablesOf(ours).map(versionAt) shouldBe versions
      database.run(Leases.find(_, start.leaseKey)).flatMap(_.holder).map(_.run) shouldBe
        Some(start.id)
    } finally first.finish(RunEnd.Succeeded()): Unit

    // Once that run has ended, the erasure deletes.
    erased(erase(ours, Seq(Anna))).erased.map(_.rows) shouldBe Seq(1L, 3L, 1L)
  }

  test(
    "a backfill that starts between the asking of an erasure and its marks is found once the " +
      "erasure holds every lease that it asked for: it deletes nothing, and says to ask again"
  ) {
    // Two sources into one table of Bronze: a backfill of the other writes the table that the
    // erasure deletes from.
    val shared = Some(s"bronze/shared/${newSourceId().value.replace('.', '_')}")
    val ours = orders(bronzeTable = shared)
    val theirs = orders(bronzeTable = shared)
    toBronze(ours, "a1.csv", s"id,amount\n$Anna,10\n$Bob,20\n")
    toBronze(theirs, "b1.csv", s"id,amount\n$Anna,77\n")
    ingested(toSilver(ours))
    ingested(toSilver(theirs))
    val versions = (tablesOf(ours) :+ silver(theirs)).map(versionAt)
    val start = ofABackfill(theirs, "history-2021")
    var first = Option.empty[LeasedRun]
    var asked = Seq.empty[Option[RunId]]
    val theirLeases = Seq(LeaseKey.of(theirs.id, Layer.Bronze), silverKey(ours))
    def marks =
      theirLeases.map(key => database.run(Leases.find(_, key)).flatMap(_.holder).map(_.run))

    // The erasure has asked which sequences there are, and has the lease of none of them, nor
    // its mark on any: nothing keeps the backfill from starting, and its first run creates it
    // and goes on, as one that writes a chunk.
    val hooks = erasingAt(ErasurePoint.BeforeItsMarks) { _ =>
      asked = marks
      val run = LeasedRun.open(database, start, versionOf(theirs), timing, TakenAtItsWord).value
      val from = java.time.Instant.parse("2021-01-01T00:00:00Z")
      run.backfill(from, from.plusSeconds(86400L * 30), 7.days) shouldBe
        a[LeasedRun.Backfill.Created]
      first = Some(run)
    }

    val refused =
      try notErased(erase(ours, Seq(Anna), hooks = hooks, sharing = Seq(theirs, ours)))
      finally first.foreach(_.finish(RunEnd.Succeeded()))

    asked shouldBe Seq(None, None)
    refused.failure shouldBe FailureClass.Transient
    refused.message shouldBe
      s"the run ${refused.run} holds the leases that it asked for, and a backfill that it did " +
      s"not ask for started meanwhile, which may write a table of ${ours.id} beside it " +
      s"(${start.leaseKey.value}). This run deleted nothing: ask for the erasure again, with " +
      "the same keys, and it waits for it"
    // It had every lease that it asked for by then, and gave them up: no table was looked at.
    (runOf(refused.run).status, deletionsOf(refused.run)) shouldBe ((RunStatus.Failed, Nil))
    (tablesOf(ours) :+ silver(theirs)).map(versionAt) shouldBe versions
    marks shouldBe Seq(None, None)
    theirLeases.map(epochOf) shouldBe Seq(2L, 2L)

    // Asked for again, it asks for the lease of the backfill with the others, and deletes.
    val done = erased(erase(ours, Seq(Anna), sharing = Seq(theirs, ours)))
    done.erased.map(_.rows) shouldBe Seq(1L, 1L)
    epochOf(start.leaseKey) shouldBe 2L
    rowsIn(silver(ours)) shouldBe Seq(Bob -> "20")
    rowsIn(silver(theirs)) shouldBe Seq(Anna -> "77")
  }

  test(
    "an erasure that finds something in its way when it is tried again, having deleted from " +
      "a table, says what it deleted, and not that it deleted nothing"
  ) {
    val ours = threePeople()
    val reached = new AtomicInteger
    // Once it has deleted from Silver, the state of the sequence of Silver is gone, as a
    // reset leaves it, and the attempt fails for a reason that passes: the next finds a
    // Silver that is not known to have what Bronze has, and stops.
    val hooks = erasingAt(ErasurePoint.AfterSilver) { _ =>
      if (reached.getAndIncrement() == 0) {
        asSuperuser { c =>
          update(
            c,
            "DELETE FROM control.source_state WHERE source_id = ? AND layer = 'silver'",
            ours.id.value
          ) shouldBe 1
        }
        throw RunFailedException.transient("the control plane gave no answer")
      }
    }

    val refused = notErased(erase(ours, Seq(Anna), hooks))

    refused.failure shouldBe FailureClass.Transient
    refused.message should (include(s"the sequence of Silver of ${ours.id} has no state") and
      include(
        s"This run had deleted 1 row from ${ours.targets.silver.value.table.value} by then, " +
          "which stay deleted, and deletes nothing more"
      ) and not include "deleted nothing.")
    rowsIn(silver(ours)).map(_._1) shouldBe Seq(Bob, Carl)
    rowsIn(bronze(ours)).map(_._1) should contain(Anna)
  }

  // ---------------------------------------------------------------------------------------------
  // What is left by one that ended halfway
  // ---------------------------------------------------------------------------------------------

  test(
    "an erasure that fails, for a reason that passes, once it has taken the lease of another " +
      "sequence and before it has announced its epoch, announces it when it is tried again, " +
      "and deletes"
  ) {
    val ours = threePeople()
    val reached = new AtomicInteger
    // The lease of Silver is its own by then, and the coordination store has the epoch of
    // the run that held it before in force: a commit held to the new one is refused there
    // until it is announced.
    val hooks = erasingAt(ErasurePoint.WithAWritersLease) { _ =>
      if (reached.getAndIncrement() == 0)
        throw RunFailedException.transient("the coordination store gave no answer")
    }

    val done = erased(erase(ours, Seq(Anna), hooks))

    // It took the lease once, and got to announce it twice: the second time as one that it
    // held already.
    reached.get shouldBe 2
    done.erased.map(_.rows) shouldBe Seq(1L, 3L, 1L)
    val record = runOf(done.run)
    (record.status, record.counts.retries) shouldBe ((RunStatus.Succeeded, Some(1)))
    rowsIn(silver(ours)).map(_._1) shouldBe Seq(Bob, Carl)
    leasesOf(ours).map(key => database.run(Leases.find(_, key)).flatMap(_.holder)) shouldBe
      Seq.fill(5)(None)
  }

  test(
    "an erasure that is asked to stop while it waits for a lease deletes nothing, gives up " +
      "all, and says that it stopped"
  ) {
    val ours = threePeople()
    val running = inFlight(ours)
    val versions = Seq(silver(ours), bronze(ours)).map(versionAt)
    try {
      // Asked to stop once it has asked for the lease that the run holds, and waits for it.
      def waits: Boolean = database.run(Leases.find(_, silverKey(ours))).flatMap(_.awaited).nonEmpty
      val outcome = erasuresOn(waits = 60.seconds).erase(
        ours,
        versionOf(ours),
        request,
        Erasures.Keys.of(ours, Seq(Seq(Anna))).value,
        Nil,
        None,
        () => waits
      )

      val stopped = notErased(outcome)
      (stopped.failure, stopped.stopped) shouldBe ((FailureClass.Transient, true))
      stopped.message should (include("was asked to stop while it waited") and
        include(running.start.id.toString) and include("deleted nothing"))
      Seq(silver(ours), bronze(ours)).map(versionAt) shouldBe versions
      database.run(Leases.find(_, silverKey(ours))).flatMap(_.awaited) shouldBe None
      (holderOf(ours), holderOf(bronze(ours)), holderOf(silver(ours))) shouldBe ((None, None, None))
      holderOfSilver(ours) shouldBe Some(running.start.id)
      (runOf(stopped.run).status, deletionsOf(stopped.run)) shouldBe ((RunStatus.Failed, Nil))
    } finally running.finish(RunEnd.Succeeded()): Unit
  }

  test(
    "an erasure whose leases ran out and were taken by another, between two of its tables, " +
      "commits nothing more, and says that it lost its lease"
  ) {
    val ours = threePeople()
    var other = Option.empty[(Erasures.Outcome.Done, Seq[Long])]

    // As a process that stalls for longer than its leases last, once it has deleted from
    // Silver: they run out, and another erasure of the same key takes every one, says what it
    // found, and deletes the rest. Then the first goes on.
    val outcome = erase(
      ours,
      Seq(Anna),
      erasingAt(ErasurePoint.AfterSilver) { start =>
        deadErasureOf(ours) shouldBe start.id
        val done = elsewhere { session =>
          erased(
            erasuresOn(session).erase(
              ours,
              versionOf(ours),
              request,
              Erasures.Keys.of(ours, Seq(Seq(Anna))).value,
              Nil,
              None
            )
          )
        }
        other = Some(done -> tablesOf(ours).map(versionAt))
      }
    )

    val lost = notErased(outcome)
    lost.failure shouldBe FailureClass.Transient
    lost.message should include(s"the run ${lost.run} lost")
    val (done, versions) = other.value
    // The other said what the first had deleted from Silver, and deleted the rest.
    done.erased.map(_.rows) shouldBe Seq(0L, 3L, 1L)
    runOf(lost.run).status shouldBe RunStatus.Abandoned
    val found = deletionsOf(lost.run).loneElement.result.value
    (found.deleted.delete.map(_.rows), found.foundBy) shouldBe ((Some(1L), Some(done.run)))
    // The first committed nothing after that, in any table, and holds nothing.
    tablesOf(ours).map(versionAt) shouldBe versions
    rowsIn(silver(ours)).map(_._1) shouldBe Seq(Bob, Carl)
    rowsIn(bronze(ours)).map(_._1) shouldBe Seq(Bob, Carl, Carl)
    leasesOf(ours).map(key => database.run(Leases.find(_, key)).flatMap(_.holder)) shouldBe
      Seq.fill(5)(None)
  }

  test(
    "what an erasure that died had deleted is said by the next one, which deletes the rest"
  ) {
    val ours = threePeople()
    val (ofSilver, ofBronze) = (silver(ours), bronze(ours))
    val before = Seq(ofSilver, ofBronze).map(versionAt)

    intercept[Died](
      erase(ours, Seq(Anna), hooks = erasingAt(ErasurePoint.AfterSilver)(_ => throw new Died))
    )

    // Silver has no row of the key, and Bronze has them all: the run says nothing.
    rowsIn(ofSilver).map(_._1) shouldBe Seq(Bob, Carl)
    rowsIn(ofBronze).map(_._1) should contain(Anna)
    val dead = holderOf(ours).value
    runOf(dead).status shouldBe RunStatus.Running
    deletionsOf(dead).loneElement.result shouldBe None
    // Its leases run out, every one.
    (Seq(ofSilver, ofBronze, silverQuarantine(ours)).map(leaseOf) ++
      Seq(LeaseKey.of(ours.id, Layer.Bronze), silverKey(ours))).foreach(runsOut)

    val done = erased(erase(ours, Seq(Anna)))

    rowsIn(ofBronze).map(_._1) shouldBe Seq(Bob, Carl, Carl)
    done.erased.map(_.rows) shouldBe Seq(0L, 3L, 1L)
    versionAt(ofSilver) shouldBe before.head + 1
    // The one that died is ended, and what it did in Silver is recorded by the one that found it.
    runOf(dead).status shouldBe RunStatus.Abandoned
    val found = deletionsOf(dead).loneElement.result.value
    (found.deleted.delete.value.version, found.deleted.delete.value.rows, found.foundBy) shouldBe
      ((before.head + 1, 1L, Some(done.run)))
  }

  test("an erasure writes again the files in which a vector hides a row of a table") {
    val ours = threePeople()
    val table = bronze(ours)
    spark.sql(
      s"ALTER TABLE delta.`${table.uri}` SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    ): Unit
    val before = versionAt(table)

    val done = erased(erase(ours, Seq(Anna)))

    rowsIn(table).map(_._1) shouldBe Seq(Bob, Carl, Carl)
    val did = done.erased.find(_.what == Erasures.What.Bronze).value
    (
      did.looked.deletionVectors,
      did.deleted.delete.value.version,
      did.deleted.purge.value.version
    ) shouldBe
      ((true, before + 1, before + 2))
    commitsOf(table).takeRight(2).map(_._2) shouldBe Seq("MERGE", "REORG")
    hasACheckpointAt(table, before + 2) shouldBe true
    // No file that the table has now has a row that a vector hides.
    deletionsOf(done.run).find(_.deletion.table == did.table).value.result.value.deleted shouldBe
      did.deleted
  }

  test(
    "an erasure writes again the files in which a vector hides a row, in Silver and in its " +
      "quarantine as in Bronze, and the source goes on after it"
  ) {
    val ours = threePeople()
    // A batch more, whose rows Silver sets apart, of the person and of another: one file of
    // its quarantine with both, which a delete of the one hides a row of. A file with the
    // records of the person alone is taken whole, and no vector is for it.
    toBronze(
      ours,
      "a2b.csv",
      s"id,amount\n$Anna,nothing\n$Bob,nought\n$Bob,21\n",
      later.plusSeconds(60)
    )
    ingested(toSilver(ours))
    setApartOf(ours) should have size 4
    val tables = tablesOf(ours)
    tables.foreach { table =>
      spark.sql(
        s"ALTER TABLE delta.`${table.uri}` " +
          "SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
      ): Unit
    }
    // With the states of the batch that came since saved, as those of the others are: the
    // erasure commits what it deletes, and nothing else.
    Layer.All.foreach(stateSaved(ours, _))
    val before = tables.map(versionAt)

    val done = erased(erase(ours, Seq(Anna)))

    // In each: its delete, which hides the rows behind a vector, and its purge, which writes
    // the files again without them.
    done.erased.map(_.rows) shouldBe Seq(1L, 4L, 2L)
    done.erased.map { did =>
      (
        did.looked.deletionVectors,
        did.deleted.delete.map(_.version),
        did.deleted.purge.map(_.version)
      )
    } shouldBe before.map(version => (true, Some(version + 1), Some(version + 2)))
    tables.map(commitsOf(_).takeRight(2).map(_._2)) shouldBe
      Seq.fill(3)(Seq("MERGE", "REORG"))
    tables.zip(before).map { case (table, version) =>
      hasACheckpointAt(table, version + 2)
    } shouldBe
      Seq(true, true, true)
    // No file that a table has now has a vector: none has a row that is hidden.
    tables.map { table =>
      DeltaLog
        .forTable(spark, table.uri)
        .update()
        .allFiles
        .collect()
        .count(_.deletionVector != null)
    } shouldBe Seq(0, 0, 0)
    peopleIn(ours).map(_.count(_ == Anna)) shouldBe Seq(0, 0, 0)
    deletionsOf(done.run).map(_.result.value.deleted).toSet shouldBe done.erased
      .map(_.deleted)
      .toSet

    // The source goes on, into Bronze and into Silver, whose run reads what the purge of
    // Bronze committed and finds no row in it.
    goesOn(ours)
    rowsIn(silver(ours)).map(_._1) shouldBe Seq(Bob, Carl, Dan)
    rowsIn(bronze(ours)).map(_._1) shouldBe Seq(Bob, Bob, Bob, Carl, Carl, Dan)
  }
}
