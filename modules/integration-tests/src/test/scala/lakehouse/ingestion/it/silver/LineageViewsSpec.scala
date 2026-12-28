package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.{Secret, Source}
import lakehouse.ingestion.core.control.{BatchId, BatchSeq, Layer, TxnAppId}
import lakehouse.ingestion.engine.silver.MaskKey
import lakehouse.ingestion.it.control.ReadsTheViews
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The views of lineage (`observability`, discovery §17, P11.5), over the history that real runs
 * leave, read as the role that reads them alone (`ingest_reader`): a source from its files to
 * Bronze and to Silver, each version of its tables with the batch that made it, a commit that
 * changed a table for a batch, each commit of the LogStore with its run, and the plan of a batch
 * of Silver without the fingerprint of the key that masked it.
 */
final class LineageViewsSpec
    extends AnyFunSuite
    with Matchers
    with SilverRunsSuite
    with ReadsTheViews {

  private def directory(of: Source): String = of.id.value.replace('.', '_')

  test(
    "a source from its files to Silver, each version of its tables with the batch that made it"
  ) {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    val second = toBronze(source, "b.csv", "id,amount\n2,20\n")
    val rebuilt = ingested(toSilver(source))
    val bronze = source.targets.bronze.table.value
    val silver = source.targets.silver.value.table.value

    // Each file with the batch that took it.
    read(
      "SELECT path, txn_app_id, batch_seq::text, status, batch_status FROM observability.files " +
        "WHERE source_id = ? ORDER BY path",
      source.id.value
    ) shouldBe Seq(
      Seq(s"${directory(source)}/a.csv", s"${source.id}/bronze", "1", "TAKEN", "COMMITTED"),
      Seq(s"${directory(source)}/b.csv", s"${source.id}/bronze", "2", "TAKEN", "COMMITTED")
    )
    // Each version of a table with the batch that made it, in Bronze and in Silver.
    read(
      "SELECT table_path, version::text, made_by, layer, batch_seq::text, " +
        "committed_by_run::text FROM observability.table_versions WHERE source_id = ? " +
        "ORDER BY layer, version",
      source.id.value
    ) shouldBe Seq(
      // The commit that made the table of Bronze, for its first batch (ADR-0037 §4).
      Seq(bronze, "0", "made", "bronze", "1", committedBy(source, 1)),
      Seq(bronze, first.toString, "rows", "bronze", "1", committedBy(source, 1)),
      Seq(bronze, second.toString, "rows", "bronze", "2", committedBy(source, 2)),
      Seq(silver, "0", "rows", "silver", "1", rebuilt.run.toString)
    )
    // And the batch of Silver says the versions of Bronze that it read: those of both batches.
    read(
      "SELECT bronze_versions_read::text, plan->>'kind' FROM observability.batches " +
        "WHERE txn_app_id = ? AND batch_seq = 1",
      app(source).value
    ) shouldBe Seq(Seq(s"""{"to": $second, "from": 0}""", "rebuild"))
  }

  test("the commits that changed a table for a batch are versions of it, and of the LogStore") {
    // A source with no Silver makes its table of Bronze without change data; given a table of
    // Silver, its next batch turns change data on, in a commit of its own, and in another has
    // the table say that it keeps statistics of the key that the source has now (ADR-0035).
    val alone = fileSource()
    drop(alone, "a.csv", "id,amount\n1,10\n")
    val first = ingested(launch(alone))
    val followed = orders(id = alone.id.value)
    drop(followed, "b.csv", "id,amount\n2,20\n")
    val second = ingested(launch(followed))
    val bronze = followed.targets.bronze.table.value

    read(
      "SELECT version::text, made_by, batch_seq::text FROM observability.table_versions " +
        "WHERE source_id = ? ORDER BY version, made_by",
      followed.id.value
    ) shouldBe Seq(
      Seq("0", "made", "1"),
      Seq("1", "rows", "1"),
      Seq("2", "change_data", "2"),
      Seq("3", "statistics", "2"),
      Seq("4", "rows", "2")
    )
    read(
      "SELECT DISTINCT table_path FROM observability.table_versions WHERE source_id = ?",
      followed.id.value
    ) shouldBe Seq(Seq(bronze))

    // Each commit of the table, with the run that made it, as the LogStore was told it.
    read(
      "SELECT version::text, run_id::text, run_kind, txn_app_id, batch_seq::text, run_status, " +
        "complete::text FROM observability.commits WHERE source_id = ? ORDER BY version",
      followed.id.value
    ) shouldBe Seq(
      Seq("0", first.run.toString, "regular", s"${followed.id}/bronze", "1", "SUCCEEDED", "true"),
      Seq("1", first.run.toString, "regular", s"${followed.id}/bronze", "1", "SUCCEEDED", "true"),
      Seq("2", second.run.toString, "regular", s"${followed.id}/bronze", "2", "SUCCEEDED", "true"),
      Seq("3", second.run.toString, "regular", s"${followed.id}/bronze", "2", "SUCCEEDED", "true"),
      Seq("4", second.run.toString, "regular", s"${followed.id}/bronze", "2", "SUCCEEDED", "true")
    )
  }

  test("the plan of a batch of Silver is read without the fingerprint of the key that masked it") {
    val source = orders(columns = "email: { silver: { mask: hmac } }")
    toBronze(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n")
    val key = MaskKey.of(new Secret("k" * 32)).value
    ingested(toSilver(source, Some(key)))
    // The control plane keeps it with the plan.
    planOf(source, 1).hmacKey shouldBe Some(key.fingerprint)

    read(
      "SELECT plan->>'kind', (plan -> 'hmac_key_fingerprint' IS NOT NULL)::text " +
        "FROM observability.batches " +
        "WHERE txn_app_id = ? AND batch_seq = 1",
      app(source).value
    ) shouldBe Seq(Seq("rebuild", "false"))
    read(
      "SELECT count(*)::text FROM observability.batches " +
        "WHERE plan::text LIKE '%' || ? || '%'",
      key.fingerprint
    ) shouldBe Seq(Seq("0"))
  }

  /** The run that committed a batch of a source in Bronze, as the control plane says. */
  private def committedBy(of: Source, seq: Long): String =
    batchOf(
      BatchId(TxnAppId.of(of.id, Layer.Bronze), BatchSeq.of(seq).value)
    ).committedBy.value.toString
}
