package lakehouse.ingestion.it.demo

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control.{Layer, Quarantine, RunStatus, TxnAppId}
import lakehouse.ingestion.it.compaction.CompactionSuite
import lakehouse.ingestion.it.demo.MultiInstanceVerifier._
import lakehouse.ingestion.it.support.ControlPlaneSchema.query
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint}
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the verifier of the demo of several processes is given, read of a real lake, registry
 * and control plane (`MultiInstanceFacts`): runs and compactions of the engine in this JVM, and
 * commits that no run of the engine made, written for real.
 *
 * Every run here is of this JVM, and no process said anything of it: what each process said is
 * held to the runs that it made by the demo itself, whose processes are processes.
 */
final class MultiInstanceFactsSpec extends AnyFunSuite with Matchers with CompactionSuite {

  /** The rules of what each process logged and the code it ended in, which nothing here is. */
  private val OfTheProcesses: Set[Rule] = Set(
    Rule.RunOfNoInvocation,
    Rule.UnreadableLogLine,
    Rule.MadeNotLogged,
    Rule.LoggedNotMade,
    Rule.LoggedNotAsItsRun,
    Rule.EndNotLogged,
    Rule.EndLoggedTwice,
    Rule.EndedNotAsLogged,
    Rule.ChainNotStopped,
    Rule.ExitNotOfItsLastRun,
    Rule.ExitNotAdmitted
  )

  private def factsOf(sources: Source*): Facts =
    asSuperuser(MultiInstanceFacts.read(spark, lakeRoot, sources, _, Nil, whole = false))

  private def broken(facts: Facts): Seq[Violation] =
    MultiInstanceVerifier.check(facts).filterNot(violation => OfTheProcesses(violation.rule))

  private def rules(facts: Facts): Set[Rule] = broken(facts).map(_.rule).toSet

  /**
   * Two sources of one table of Bronze and one of Silver, each with a batch in both. The table
   * of Silver is partitioned by a column of their key and not by the source, as the
   * configuration lets a table of several sources be, so its compaction is of the table whole,
   * under the leases of both (ADR-0031 §1, ADR-0033 §1). Ours set a record apart.
   */
  private def twoSourcesOfTwoTables(): (Source, Source) = {
    val theirs = orders(keys = "id, region", partitionBy = "[region]")
    val ours = orders(
      keys = "id, region",
      partitionBy = "[region]",
      rejected = "0.5",
      bronzeTable = Some(theirs.targets.bronze.table.value),
      silverTable = Some(theirs.targets.silver.value.table.value)
    )
    toBronze(theirs, "t1.csv", "id,region,amount\n7,north,70\n")
    toBronze(ours, "a1.csv", "id,region,amount\n1,north,10\n4,north,40\n3,north\n", later)
    ingested(toSilver(theirs, others = Seq(ours.id)))
    ingested(toSilver(ours, others = Seq(theirs.id)))
    (ours, theirs)
  }

  test(
    "two sources of a table of Bronze and of one of Silver, and a compaction of each: the facts " +
      "are those that were made, and break no rule"
  ) {
    val (ours, theirs) = twoSourcesOfTwoTables()
    val inBronze = compacted(compactionsOn().compact(ours, versionOf(ours), Layer.Bronze)).run
    // With no attempt without the leases, the compaction of Silver is made under them.
    val inSilver = compacted(
      compactionsOn(attempts = 0)
        .compact(ours, versionOf(ours), Layer.Silver, others = Seq(theirs.id))
    ).run

    val facts = factsOf(ours, theirs)
    broken(facts) shouldBe empty

    val (b, s) = (ours.targets.bronze.table.value, ours.targets.silver.value.table.value)
    def table(name: String): Table = facts.tables.find(_.name == name).getOrElse(fail(name))

    val bronze = table(b)
    bronze.writers shouldBe Set(Writer(ours.id, Layer.Bronze), Writer(theirs.id, Layer.Bronze))
    bronze.versions shouldBe (0L to bronze.versions.max)
    bronze.registeredAt shouldBe Some(-1L)
    val compactedBronze = bronze.commits.maxBy(_.version)
    compactedBronze shouldBe
      Commit(compactedBronze.version, Some(inBronze), Some("OPTIMIZE"), changesData = false)
    bronze.entries.map(e => e.version -> e.run) shouldBe bronze.commits.map(c => c.version -> c.run)
    bronze.commits.filter(_.version < compactedBronze.version).foreach(_.changesData shouldBe true)

    // The quarantine of ours, written by its sequence into Bronze alone.
    val setApart = table(Quarantine.table(ours.id, Layer.Bronze).value)
    setApart.writers shouldBe Set(Writer(ours.id, Layer.Bronze))

    val silver = table(s)
    val compactedSilver = silver.commits.maxBy(_.version).version
    silver.commits.maxBy(_.version).run shouldBe Some(inSilver)
    facts.runs.find(_.id == inSilver).flatMap(_.compaction) shouldBe Some(
      Compaction(s, Some(compactedSilver), Some(true), Viewed.Yes(compactedSilver))
    )
    facts.runs.find(_.id == inBronze).flatMap(_.compaction) shouldBe Some(
      Compaction(b, Some(compactedBronze.version), Some(false), Viewed.Yes(compactedBronze.version))
    )

    // The commit of each batch, in the table of its rows, holds the transaction of its sequence
    // and says the state of it, of this control plane (ADR-0037 §1); the commit of what a batch
    // set apart holds the transaction, and says no state.
    val plane = asSuperuser(query(_, "SELECT id::text FROM control.control_plane")).head.head
    facts.controlPlane shouldBe plane
    Seq(bronze -> Layer.Bronze, silver -> Layer.Silver).foreach { case (rows, layer) =>
      rows.ofRows shouldBe true
      val ofBatches = rows.commits.filter(_.batches.nonEmpty)
      ofBatches.flatMap(_.batches).toSet shouldBe
        Set(TxnAppId.of(ours.id, layer).value, TxnAppId.of(theirs.id, layer).value)
      ofBatches.map(_.controlPlane).distinct shouldBe Seq(Some(plane))
    }
    setApart.ofRows shouldBe false
    setApart.commits.map(c => c.batches -> c.controlPlane) shouldBe
      Seq(Seq(TxnAppId.of(ours.id, Layer.Bronze).value) -> None)

    // The rows on each side of each compaction: the same, and some.
    facts.kept.map(k => k.table -> k.version) should contain theSameElementsAs
      Seq(b -> compactedBronze.version, s -> compactedSilver)
    facts.kept.foreach { kept =>
      kept.rows.value.after shouldBe kept.rows.value.before
      kept.rows.value.before should not be empty
    }
    facts.kept.find(_.table == s).map(_.rows.value.before.values.sum) shouldBe Some(3L)

    // One run after another, in one JVM: no two sources at once, and a compaction under leases.
    MultiInstanceVerifier.notShown(
      facts,
      Seq(Shown.TwoSourcesAtOnce(b), Shown.CompactedUnderLeases(s))
    ) shouldBe Seq(Shown.TwoSourcesAtOnce(b))
  }

  test(
    "a compaction that died after its commit is not known until the next compaction of its " +
      "table looks for it, and then is as its commit says"
  ) {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    val table = bronze(orders)

    val dead = diesAtItsCommit(LogPoint.AfterPublish, table)(compact(orders, Layer.Bronze))
    rules(factsOf(orders)) shouldBe
      Set(Rule.StillRunning, Rule.CompactionUnknown, Rule.CompactionNotAsSaid)

    val next = compacted(compact(orders, Layer.Bronze)).run
    val facts = factsOf(orders)
    broken(facts) shouldBe empty
    val version = facts.tables.flatMap(_.commits).find(_.run.contains(dead)).map(_.version)
    version should not be empty
    val died = facts.runs.find(_.id == dead).getOrElse(fail("no run"))
    died.status shouldBe RunStatus.Abandoned
    died.compaction.map(c => (c.said, c.viewed)) shouldBe Some((version, Viewed.Yes(version.get)))
    facts.runs.find(_.id == next).flatMap(_.compaction).map(c => (c.said, c.viewed)) shouldBe
      Some((None, Viewed.No))
  }

  test("a commit that no run of the engine made, and an OPTIMIZE that no compaction made") {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    val uri = bronze(orders).uri
    val name = orders.targets.bronze.table.value
    val ofTheEngine = tableVersion(orders)

    // A writer that is no run of the engine, through the LogStore of the deployment: an append
    // of a row that is there, and a compaction of the table.
    spark.read.format("delta").load(uri).limit(1).write.format("delta").mode("append").save(uri)
    DeltaTable.forPath(spark, uri).optimize().executeCompaction(): Unit
    // And one under a number of the sequence of the source, as another control plane over the
    // lake would write its batch: of no run of this one, and with no state of this one.
    val sequence = TxnAppId.of(orders.id, Layer.Bronze).value
    spark.read
      .format("delta")
      .load(uri)
      .limit(1)
      .write
      .format("delta")
      .mode("append")
      .option("txnAppId", sequence)
      .option("txnVersion", 99L)
      .save(uri)

    val facts = factsOf(orders)
    broken(facts).map(_.toString) shouldBe Seq(
      s"CommitOfNoRun: version ${ofTheEngine + 1} of $name says no run",
      s"CommitOfNoRun: version ${ofTheEngine + 2} of $name says no run",
      s"CommitOfNoRun: version ${ofTheEngine + 3} of $name says no run",
      s"CommitWithoutItsState: version ${ofTheEngine + 3} of $name holds the batch of " +
        s"$sequence, and says no state of its sequence"
    )
    facts.tables
      .find(_.name == name)
      .map(_.commits.filter(_.version > ofTheEngine).map(_.operation)) shouldBe
      Some(Seq(Some("WRITE"), Some("OPTIMIZE"), Some("WRITE")))
  }

  test(
    "what the reader cannot read is said with why: the rows of a version whose file is gone, " +
      "and a commit file that is half written"
  ) {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    val table = bronze(orders)
    val name = orders.targets.bronze.table.value
    val compaction = compacted(compact(orders, Layer.Bronze)).run
    val directory = Paths.get(URI.create(table.uri))
    val version = factsOf(orders).tables.flatMap(_.commits).find(_.run.contains(compaction)).value

    // A file that the version before the compaction reads, and the compaction wrote again: gone,
    // as a VACUUM with less retention than the table's leaves it.
    val gone = DeltaLog
      .forTable(spark, table.uri)
      .getSnapshotAt(version.version - 1)
      .allFiles
      .collect()
      .head
      .path
    Files.delete(directory.resolve(gone))
    DeltaLog.clearCache()
    val notRead = broken(factsOf(orders))
    notRead.map(_.rule) shouldBe Seq(Rule.RowsNotCompared)
    notRead.head.message should include(
      s"version ${version.version} of $name is of a compaction, and its rows were not compared " +
        s"with those of the version before it: Delta could not read version ${version.version - 1}: "
    )
    notRead.head.message should include(gone)

    // The commit of the compaction, cut short in the middle of a line, as a disk that filled up
    // leaves a file: it is no commit, and the compaction says a commit that the log has not.
    val file = directory.resolve(f"_delta_log/${version.version}%020d.json")
    val text = new String(Files.readAllBytes(file), UTF_8)
    Files.write(file, text.take(text.length / 2).getBytes(UTF_8))
    DeltaLog.clearCache()
    val torn = broken(factsOf(orders))
    torn.map(_.rule).toSet shouldBe
      Set(Rule.UnreadableCommit, Rule.CompactionNotAsSaid, Rule.ViewNotAsTheLog)
    torn.find(_.rule == Rule.UnreadableCommit).value.message should startWith(
      s"the file of version ${version.version} of $name is no commit: its line "
    )
    torn.find(_.rule == Rule.UnreadableCommit).value.message should include("is no JSON: ")
  }
}
