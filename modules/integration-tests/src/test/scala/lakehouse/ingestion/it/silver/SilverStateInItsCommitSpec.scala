package lakehouse.ingestion.it.silver

import io.circe.Json
import lakehouse.ingestion.core.config.{ConnectorKind, Secret, Source, SourceId, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.StoredJson
import lakehouse.ingestion.engine.delta.CommitMetadata
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.{MaskKey, SilverCursor}
import lakehouse.ingestion.it.support.ControlPlaneSchema.query
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{CommitInfo, FileAction, SetTransaction}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The state of a sequence of Silver is in the commit of its last batch (ADR-0037 §1): the commit
 * that holds the transaction of a batch says the version of Bronze that the sequence has read to
 * and the fingerprint of the key of its masks, with the control plane that its run is of. By a
 * rebuild, by the merge of a range and by a batch that changes no row; and by no commit that a
 * batch makes before that of its rows. And the write that makes a table of Silver gives it the
 * feature that a saved state needs (§5).
 *
 * What a reconciliation says is with its tests (`ReconcileDeletesSpec`), and what a writer that
 * is held to a state does, with those of the writer (`SilverWriterSpec`).
 */
final class SilverStateInItsCommitSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  private val thisKey = MaskKey.of(new Secret("k" * 32)).value

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "the source changed in Silver").value

  private def controlPlane: String =
    asSuperuser(c => query(c, "SELECT id::text FROM control.control_plane")).head.head

  /** The commits of a table: the transactions of each, and what it says of itself. */
  private def commitsOf(table: TableLocation): Seq[(Long, Seq[(String, Long)], Option[String])] =
    DeltaLog.forTable(spark, table.uri).getChanges(0L).toSeq.map { case (version, actions) =>
      (
        version,
        actions.collect { case t: SetTransaction => t.appId -> t.version },
        actions.collectFirst { case info: CommitInfo => info.userMetadata }.flatten
      )
    }

  /** What the commit that holds a batch of a source in its table of Silver says under `state`. */
  private def stateOf(of: Source, seq: Long): Option[Json] = {
    val at = delta.committedAt(silver(of), BatchId(app(of), BatchSeq.of(seq).value)).value
    commitsOf(silver(of))
      .collectFirst { case (`at`, _, said) => said }
      .flatten
      .flatMap(StoredJson.parse(_).toOption)
      .flatMap(_.hcursor.get[Json]("state").toOption)
  }

  /** The state that a commit of this control plane says, of a sequence at a cursor. */
  private def at(cursor: SilverCursor): Json = Json.obj(
    "format" -> Json.fromInt(1),
    "control_plane" -> Json.fromString(controlPlane),
    "after" -> Json.obj("watermark" -> cursor.json)
  )

  test(
    "the commit of each batch of Silver says the state of its sequence after it, with its " +
      "control plane"
  ) {
    val source = orders(columns = "email: { silver: { mask: hmac } }")
    val masks = Some(thisKey.fingerprint)

    // A rebuild, the first batch of the source: the cursor, and the key that masked its rows.
    val first = toBronze(source, "a.csv", "id,email\n1,a@x.io\n2,b@x.io\n")
    ingested(toSilver(source, Some(thisKey)))
    cursorOf(source).value shouldBe SilverCursor(first, masks)
    stateOf(source, 1) shouldBe Some(at(SilverCursor(first, masks)))

    // The merge of a range.
    val second =
      toBronze(source, "b.csv", "id,email\n2,b2@x.io\n3,c@x.io\n", anHourAgo.plusSeconds(60))
    ingested(toSilver(source, Some(thisKey)))
    stateOf(source, 2) shouldBe Some(at(SilverCursor(second, masks)))

    // And a batch that changes no row: of a batch of Bronze with no row, which is a commit of
    // its table all the same (§4). The commit of Silver is of its transaction alone, and says
    // where the sequence is as one with rows does.
    val third = toBronze(source, "empty.csv", "", anHourAgo.plusSeconds(120))
    third shouldBe second + 1
    ingested(toSilver(source, Some(thisKey)))
    val alone = delta.committedAt(silver(source), BatchId(app(source), BatchSeq.of(3).value)).value
    DeltaLog
      .forTable(spark, silver(source).uri)
      .getChanges(alone)
      .next()
      ._2
      .collect { case f: FileAction => f.path } shouldBe empty
    stateOf(source, 3) shouldBe Some(at(SilverCursor(third, masks)))
    cursorOf(source).value shouldBe SilverCursor(third, masks)

    // Each as the engine reads it back, and no commit of the table has a transaction and no
    // state.
    val said = commitsOf(silver(source))
    said.map(_._2) shouldBe (1L to 3L).map(seq => Seq(app(source).value -> seq))
    said.flatMap(_._3).flatMap(CommitMetadata.stateOf).flatMap(_.watermark) shouldBe
      Seq(first, second, third).map(SilverCursor(_, masks).json)
  }

  test("the first batch of a table of Silver makes it with the feature, however it makes it") {
    def writerFeatures(of: Source): Set[String] =
      DeltaLog.forTable(spark, silver(of).uri).update().protocol.writerFeatures.value

    // A table that its source alone writes is made by an overwrite of the whole table.
    val own = orders()
    toBronze(own, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(own))
    versionAt(silver(own)) shouldBe 0L
    writerFeatures(own) should contain("domainMetadata")

    // One that other sources of the configuration write too, by an overwrite of the rows of
    // its source. (That a write of no row makes it so is a fact of Delta's:
    // `DeltaDomainMetadataContractSpec`.)
    val shared = orders()
    toBronze(shared, "a.csv", "id,amount\n1,10\n")
    val other = SourceId.parse("shop.another").value
    ingested(toSilver(shared, others = Seq(other)))
    versionAt(silver(shared)) shouldBe 0L
    writerFeatures(shared) should contain("domainMetadata")
  }

  test(
    "of the commits of a rebuild that gives its table another partitioning, that of its rows " +
      "alone says the state"
  ) {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(source))
    val byKey = orders(id = source.id.value, partitionBy = "[id]")
    actions.resetSilver(byKey, versionOf(byKey), asked) shouldBe a[OperatorActions.Outcome.Done]

    ingested(toSilver(byKey))

    // The commit of the first batch, and the four of the rebuild after the reset: what the
    // table says of its statistics, twice, its partitioning, and the rows (ADR-0035). The
    // transaction of the batch is in the last, and so is the state, and in no other.
    val said = commitsOf(silver(byKey))
    said.map(_._2) shouldBe
      Seq(Seq(app(source).value -> 1L), Nil, Nil, Nil, Seq(app(source).value -> 2L))
    said.map(_._3.flatMap(CommitMetadata.stateOf).flatMap(_.watermark)) shouldBe Seq(
      Some(SilverCursor(first, None).json),
      None,
      None,
      None,
      Some(SilverCursor(first, None).json)
    )
    // Each of the three says the batch that it is made for, and that it changes the table.
    val second = BatchId(app(source), BatchSeq.of(2).value)
    said.slice(1, 4).flatMap(_._3).flatMap(CommitMetadata.tableChangeOf(_, second)) should
      have size 3
  }

  test(
    "a batch that changes more of its table than its commit can say is refused with nothing " +
      "written, and a table made anew takes it"
  ) {
    // Bronze takes very many columns in two batches, each within what its commit says. The
    // range of Silver that reads both would say them all at once, with its state, in a line
    // that is read within a limit (ADR-0037 §3).
    val half = 400
    val names =
      (1 to 2 * half).map(n => f"a_column_that_the_source_of_the_orders_added_to_its_file_$n%04d")
    def file(id: Int, columns: Seq[String]): String =
      s"id,amount,${columns.mkString(",")}\n$id,${id * 10},${columns.map(_ => "x").mkString(",")}\n"
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    val second = toBronze(source, "b.csv", file(2, names.take(half)), anHourAgo.plusSeconds(60))
    val last = toBronze(source, "c.csv", file(3, names), anHourAgo.plusSeconds(120))

    val refused = failed(toSilver(source))
    refused.failure shouldBe FailureClass.Permanent
    refused.message should include("would say the state of its sequence")
    refused.message should include("Nothing was written, and the batch stays planned")
    refused.message should include("the way on is a table of Silver made anew")
    // Nothing of it is in the table, and the batch waits.
    versionAt(silver(source)) shouldBe 0L
    delta.lastVersion(silver(source), app(source)) shouldBe Some(1L)
    statuses(source) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")
    silverRows(source) shouldBe Seq(("1", "10", first, 1L))

    // The way on that the message says: the batch given up, another table named, the state
    // reset, and the source run again. The rebuild makes the table, which says no change.
    actions.abandon(
      source,
      versionOf(source),
      BatchSeq.of(2).value,
      asked,
      layer = Layer.Silver
    ) shouldBe a[OperatorActions.Outcome.Done]
    val anew = orders(id = source.id.value, silverTable = Some(s"silver/anew/${source.id.value}"))
    actions.resetSilver(anew, versionOf(anew), asked) shouldBe a[OperatorActions.Outcome.Done]
    ingested(toSilver(anew))

    silverRows(anew) shouldBe Seq(
      ("1", "10", first, 3L),
      ("2", "20", second, 3L),
      ("3", "30", last, 3L)
    )
    spark.read.format("delta").load(silver(anew).uri).columns.toSeq should
      contain allElementsOf names
    stateOf(anew, 3) shouldBe Some(at(SilverCursor(last, None)))
    // And the table of before is as it was.
    versionAt(silver(source)) shouldBe 0L
  }
}
