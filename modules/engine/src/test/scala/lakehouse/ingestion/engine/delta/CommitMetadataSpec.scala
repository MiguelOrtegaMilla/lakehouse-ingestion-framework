package lakehouse.ingestion.engine.delta

import java.time.Instant
import java.util.UUID

import scala.concurrent.duration._

import io.circe.Json
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{
  BatchId,
  BatchSeq,
  Compaction,
  Layer,
  RunId,
  RunKind,
  TableChange,
  TxnAppId
}
import lakehouse.ingestion.engine.control.StoredJson
import org.apache.spark.sql.types.{DecimalType, IntegerType, LongType, StringType, StructField}
import org.scalatest.{EitherValues, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** What a commit of the engine says of itself (ADR-0005 §3, step 5). */
final class CommitMetadataSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues {

  private val run = RunId.parse("019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b").value
  private val source = SourceId.parse("sales.returns").value
  private val batch = BatchId(TxnAppId.of(source, Layer.Bronze), BatchSeq.of(42).value)

  test("a commit says its run and its batch in one form, which its readers depend on") {
    // What DESCRIBE HISTORY shows next to a version: a name or an order that changes here
    // changes for whoever reads it there.
    CommitMetadata(run, source, batch).text shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/bronze","batch_seq":42}"""
    CommitMetadata.WriteOption shouldBe "userMetadata"
  }

  test(
    "the commit of a reconciliation says what its source said the time was, to the microsecond"
  ) {
    // ADR-0028 §8: what it marks is true of the source at that moment. Last, after what every
    // commit says, and by no commit that has none.
    val asked = java.time.Instant.parse("2026-12-02T12:00:00.123456Z")
    CommitMetadata(run, source, batch, sourceClock = Some(asked)).text shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/bronze","batch_seq":42,""" +
      """"source_clock":"2026-12-02T12:00:00.123456Z"}"""
    CommitMetadata(run, source, batch).text should not include "source_clock"

    // Read back from the commit that holds the transaction of a batch, as it was said; and
    // none, from one that says none, that is no line of the engine, or whose clock is no moment.
    CommitMetadata.sourceClockOf(
      CommitMetadata(run, source, batch, sourceClock = Some(asked)).text
    ) shouldBe Some(asked)
    CommitMetadata.sourceClockOf(CommitMetadata(run, source, batch).text) shouldBe None
    CommitMetadata.sourceClockOf("the notes of an operator") shouldBe None
    CommitMetadata.sourceClockOf("""{"source_clock":"yesterday"}""") shouldBe None
    CommitMetadata.sourceClockOf("""{"source_clock":7}""") shouldBe None
  }

  test("the merge of a range says how many of its changes came late, and against which version") {
    // Last, and the two together: a number is of the table as it was at a version.
    val late = CommitMetadata.Late(rows = 2, asOfVersion = 14)
    CommitMetadata(run, source, batch, late = Some(late)).text shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/bronze","batch_seq":42,""" +
      """"late":{"rows":2,"as_of_version":14}}"""
    CommitMetadata.lateOf(CommitMetadata(run, source, batch, late = Some(late)).text) shouldBe
      Some(late)

    // None came late, which is not that it is not said.
    val none = CommitMetadata.Late(rows = 0, asOfVersion = 0)
    CommitMetadata.lateOf(CommitMetadata(run, source, batch, late = Some(none)).text) shouldBe
      Some(none)
    CommitMetadata(run, source, batch).text should not include "late"
    CommitMetadata.lateOf(CommitMetadata(run, source, batch).text) shouldBe None
  }

  test("what is not said of the changes that came late as the engine says it is not known") {
    Seq(
      "the notes of an operator",
      """{"late":2}""",
      """{"late":{}}""",
      """{"late":{"rows":2}}""",
      """{"late":{"as_of_version":14}}""",
      """{"late":{"rows":-1,"as_of_version":14}}""",
      """{"late":{"rows":2,"as_of_version":-1}}""",
      """{"late":{"rows":1.5,"as_of_version":14}}""",
      """{"late":{"rows":"two","as_of_version":14}}""",
      """{"late":{"rows":2,"as_of_version":null}}"""
    ).foreach(text => withClue(s"$text: ")(CommitMetadata.lateOf(text) shouldBe None))
  }

  test("a reader of a commit passes over what it does not know, as the versions before did") {
    // A run of the version before may meet a commit of this one, and finish its batch: each
    // reader asks for its field by its name, and takes the commit for what it took it for
    // without the new one. A change of this is a change of what an upgrade can meet.
    val asked = java.time.Instant.parse("2026-12-02T12:00:00.123456Z")
    val said = CommitMetadata(
      run,
      source,
      batch,
      sourceClock = Some(asked),
      plan = Some("a-plan"),
      tableChange = Some(TableChange.ChangeData)
    )
    val more = Seq(
      said.copy(late = Some(CommitMetadata.Late(2, 14))).text,
      // And one of a version after this, whatever the form of what it says.
      said.text.stripSuffix("}") + ""","said_later":{"a":[1,{"b":null}],"run_id":"none"}}"""
    )

    (said.text +: more).foreach { text =>
      withClue(s"$text: ") {
        CommitMetadata.runOf(text) shouldBe Some(run)
        CommitMetadata.planOf(text) shouldBe Some("a-plan")
        CommitMetadata.sourceClockOf(text) shouldBe Some(asked)
        CommitMetadata.tableChangeOf(text, batch) shouldBe Some(TableChange.ChangeData)
      }
    }
    val compacted = CommitMetadata
      .compaction(run, source, batch.app, whole = true, underLeases = false)
    CommitMetadata.compactionOf(
      compacted.stripSuffix("}") + ""","late":{"rows":2,"as_of_version":14}}""",
      run
    ) shouldBe CommitMetadata.compactionOf(compacted, run)
  }

  test("the largest number of a batch and the longest id of a source are said whole") {
    val longest = SourceId.parse("s" * SourceId.MaxBytes).value
    val app = TxnAppId.of(longest, Layer.Silver)
    val last = CommitMetadata(run, longest, BatchId(app, BatchSeq.of(Long.MaxValue).value))

    last.text should not include "\n"
    StoredJson.parse(last.text).value shouldBe Json.obj(
      "run_id" -> Json.fromString(run.toString),
      "source_id" -> Json.fromString(longest.value),
      "txn_app_id" -> Json.fromString(app.value),
      "batch_seq" -> Json.fromLong(Long.MaxValue)
    )
  }

  test("a commit that changes its table says what, by names and types and never a value") {
    val change = SchemaChange(
      added = Vector(StructField("note", StringType), StructField("total", DecimalType(12, 2))),
      widened = Vector(SchemaChange.Widening("qty", IntegerType, LongType)),
      rescued = Vector("extra"),
      missing = Vector("old"),
      rescuedData = true
    )

    CommitMetadata(run, source, batch, change).text shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/bronze","batch_seq":42,"schema":{"added":[{"name":""" +
      """"note","type":"STRING"},{"name":"total","type":"DECIMAL(12,2)"}],"widened":[""" +
      """{"name":"qty","from":"INT","to":"BIGINT"}],"rescued":["extra"],"missing":["old"],""" +
      """"rescued_data_added":true}}"""
    change.summary shouldBe
      "added note (STRING), total (DECIMAL(12,2)); widened qty (INT to BIGINT); rescued " +
      "extra; missing old; _rescued_data added"
  }

  test("the columns of a read that a table gains are said under of_the_read, only where any is") {
    // The file of a row, and `_rescued_data` with nothing in it: the engine's, which a read
    // gives its rows, in a table that a source with no such column made.
    val gained = SchemaChange.Unchanged.copy(ofTheRead = Vector("_source_file", "_rescued_data"))

    CommitMetadata(run, source, batch, gained).text shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/bronze","batch_seq":42,"schema":{"added":[],""" +
      """"widened":[],"rescued":[],"missing":[],"rescued_data_added":false,""" +
      """"of_the_read":["_source_file","_rescued_data"]}}"""
    gained.summary shouldBe "_source_file, _rescued_data added"
    gained.changesTable shouldBe true
    gained.isEmpty shouldBe false
    gained.widens shouldBe false
    gained.replacesSchema shouldBe false

    // Beside a rescue that adds `_rescued_data`, which says so as it always did.
    val rescued = SchemaChange.Unchanged.copy(
      rescued = Vector("extra"),
      rescuedData = true,
      ofTheRead = Vector("_source_file")
    )
    rescued.summary shouldBe "rescued extra; _rescued_data added; _source_file added"
    CommitMetadata(run, source, batch, rescued).text should endWith(
      """"rescued":["extra"],"missing":[],"rescued_data_added":true,""" +
        """"of_the_read":["_source_file"]}}"""
    )
    // And a change that has none is written as it was.
    SchemaChange.Unchanged.copy(missing = Vector("old")).json.hcursor.keys.value.toSeq shouldBe
      Seq("added", "widened", "rescued", "missing", "rescued_data_added")
  }

  test("a change within a column is said under within, by its path, and only where there is one") {
    import SchemaChange.{Inside, Step, Within}
    val items = Inside("order", Vector(Step.Field("items"), Step.Element, Step.Field("qty")))
    val change = SchemaChange.Unchanged.copy(
      added = Vector(StructField("note", StringType)),
      within = Within(
        added = Vector(Within.Added(Inside("s", Vector(Step.Field("b"))), StringType)),
        widened = Vector(
          Within.Widened(items, IntegerType, LongType),
          Within.Widened(Inside("m", Vector(Step.Key)), IntegerType, LongType)
        ),
        rescued = Vector(Inside("m", Vector(Step.Value, Step.Field("extra")))),
        missing = Vector(Inside("a.b", Vector(Step.Field("c.d"))))
      )
    )

    CommitMetadata(run, source, batch, change).text shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/bronze","batch_seq":42,"schema":{"added":[{"name":""" +
      """"note","type":"STRING"}],"widened":[],"rescued":[],"missing":[],""" +
      """"rescued_data_added":false,"within":{"added":[{"name":"s","path":["b"],""" +
      """"type":"STRING"}],"widened":[{"name":"order","path":["items","{element}","qty"],""" +
      """"from":"INT","to":"BIGINT"},{"name":"m","path":["{key}"],"from":"INT","to":""" +
      """"BIGINT"}],"rescued":[{"name":"m","path":["{value}","extra"]}],"missing":[""" +
      """{"name":"a.b","path":["c.d"]}]}}}"""
    change.summary shouldBe
      "added note (STRING), s.b (STRING); widened order.items.{element}.qty (INT to BIGINT), " +
      "m.{key} (INT to BIGINT); rescued m.{value}.extra; missing `a.b`.`c.d`"
    change.changesTable shouldBe true
    change.widens shouldBe true

    // A change of the first level alone is written as it was before there was within.
    CommitMetadata(run, source, batch, change.copy(within = Within.Empty)).text should
      not include "within"
    // A change within alone changes the table, and is something to say.
    val nested = SchemaChange.Unchanged.copy(within = change.within)
    nested.isEmpty shouldBe false
    nested.changesTable shouldBe true
  }

  test("the names of the tests of injection are said in a commit as they are, and in no line") {
    val names = Vector(
      "a\"b",
      "it's",
      "t`ick",
      "a.b",
      "x--y",
      "p/*q",
      "'; DROP TABLE canary; --",
      "ñandú",
      "a|b",
      "a\\b",
      "line\nfeed"
    )
    val change = SchemaChange.Unchanged.copy(
      added = names.map(StructField(_, StringType)),
      rescued = names,
      missing = names
    )
    val text = CommitMetadata(run, source, batch, change).text

    // JSON, read back to the same names: a quote, a backslash and a line feed escaped in it.
    text should not include "\n"
    val schema = StoredJson.parse(text).value.hcursor.downField("schema")
    schema
      .downField("added")
      .as[Vector[Json]]
      .value
      .map(_.hcursor.get[String]("name").value) shouldBe
      names
    schema.get[Vector[String]]("rescued").value shouldBe names
    schema.get[Vector[String]]("missing").value shouldBe names
    // The summary that a run logs is one line, the line feed shown by its escape.
    change.summary should not include "\n"
    change.summary should include("missing a\"b, it's, t`ick")
    change.summary should include("line\\nfeed")
  }

  test("a commit that changes a table and not its rows says what, by name, after its batch") {
    // Discovery §17, P11.4: the same line as the commit of the rows of a batch, and what it
    // changes, which no commit of rows says.
    CommitMetadata(run, source, batch, tableChange = Some(TableChange.TypeWidening)).text shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/bronze","batch_seq":42,"table_change":"type_widening"}"""
    Seq(
      TableChange.ChangeData,
      TableChange.TypeWidening,
      TableChange.Partitioning,
      TableChange.StagingEmptied
    ).map(_.name) shouldBe Seq("change_data", "type_widening", "partitioning", "staging_emptied")
    CommitMetadata(run, source, batch).text should not include "table_change"

    // What a reader of the commit of a batch asks of it, it does not have: no plan, and no
    // clock of its source.
    val said = CommitMetadata(run, source, batch, tableChange = Some(TableChange.ChangeData)).text
    CommitMetadata.planOf(said) shouldBe None
    CommitMetadata.sourceClockOf(said) shouldBe None
    CommitMetadata.runOf(said) shouldBe Some(run)
  }

  test("the commits that empty a staging say the last batch that it staged, where it has one") {
    val sequence = TxnAppId.of(source, Layer.Silver)
    val seven = BatchSeq.of(7).value

    CommitMetadata.emptiedStaging(run, source, sequence, Some(seven)) shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/silver","batch_seq":7,"table_change":"staging_emptied"}"""
    CommitMetadata.emptiedStaging(run, source, sequence, Some(seven)) shouldBe
      CommitMetadata(
        run,
        source,
        BatchId(sequence, seven),
        tableChange = Some(TableChange.StagingEmptied)
      ).text
    // A staging that has the transaction of no batch: no batch is said, and nothing else is.
    CommitMetadata.emptiedStaging(run, source, sequence, None) shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/silver","table_change":"staging_emptied"}"""
  }

  test("a commit is read for what it changed of its table for a batch, and for no other") {
    val said = CommitMetadata(run, source, batch, tableChange = Some(TableChange.Partitioning)).text

    CommitMetadata.tableChangeOf(said, batch) shouldBe Some(TableChange.Partitioning)
    // Another number, or another sequence.
    CommitMetadata.tableChangeOf(said, BatchId(batch.app, BatchSeq.of(43).value)) shouldBe None
    CommitMetadata.tableChangeOf(
      said,
      BatchId(TxnAppId.of(source, Layer.Silver), batch.seq)
    ) shouldBe
      None
    // The commit of the rows of the batch, and what no line of the engine says.
    CommitMetadata.tableChangeOf(CommitMetadata(run, source, batch).text, batch) shouldBe None
    CommitMetadata.tableChangeOf("the notes of an operator", batch) shouldBe None
    CommitMetadata.tableChangeOf(said.replace("partitioning", "dropped"), batch) shouldBe None
    // And the emptying of a staging, for the batch that it names.
    CommitMetadata.tableChangeOf(
      CommitMetadata.emptiedStaging(run, source, batch.app, Some(batch.seq)),
      batch
    ) shouldBe Some(TableChange.StagingEmptied)
  }

  test("the two commits of a vacuum say its run and that they are of one, and are of no batch") {
    // ADR-0034: of the source that asked for it and of the regular sequence of that source in
    // its layer, beside whose runs it is seen.
    val sequence = TxnAppId.of(source, Layer.Bronze)
    val said = CommitMetadata.vacuum(run, source, sequence)
    said shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/bronze","table_change":"vacuum"}"""
    TableChange.parse("vacuum") shouldBe Right(TableChange.Vacuum)
    CommitMetadata.runOf(said) shouldBe Some(run)

    // They are found by their run, among the commits that it made.
    CommitMetadata.ofTheVacuum(said, run) shouldBe true
    CommitMetadata.ofTheVacuum(said, RunId.generate()) shouldBe false
    // No other commit of the engine is taken for one, nor what is no commit of the engine.
    Seq(
      CommitMetadata(run, source, batch).text,
      CommitMetadata(run, source, batch, tableChange = Some(TableChange.TypeWidening)).text,
      CommitMetadata.compaction(run, source, sequence, whole = true, underLeases = false),
      CommitMetadata.emptiedStaging(run, source, batch.app, Some(batch.seq)),
      "a vacuum",
      s"""{"run_id":"$run"}"""
    ).foreach(other => withClue(other)(CommitMetadata.ofTheVacuum(other, run) shouldBe false))
    // And they are of no batch: nothing that asks a table what was changed for one takes them.
    CommitMetadata.tableChangeOf(said, batch) shouldBe None
    CommitMetadata.compactionOf(said, run) shouldBe None
  }

  test(
    "the commits of a run that deletes rows say its run and what it is, an expiry or an " +
      "erasure, and nothing of what they delete"
  ) {
    // ADR-0035: of the source that asked for it and of the regular sequence of that source in
    // its layer, beside whose runs it is seen.
    val sequence = TxnAppId.of(source, Layer.Bronze)
    val said = CommitMetadata.deletion(run, source, sequence, RunKind.Expire)
    said shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/bronze","deletes":"expire"}"""
    CommitMetadata.deletion(run, source, sequence, RunKind.Erase) should
      endWith(""""deletes":"erase"}""")
    CommitMetadata.runOf(said) shouldBe Some(run)

    // They are found by their run, among the commits that it made.
    CommitMetadata.ofTheDeletion(said, run) shouldBe true
    CommitMetadata.ofTheDeletion(said, RunId.generate()) shouldBe false
    // No other commit of the engine is taken for one, nor what is no commit of the engine.
    Seq(
      CommitMetadata(run, source, batch).text,
      CommitMetadata.vacuum(run, source, sequence),
      CommitMetadata.compaction(run, source, sequence, whole = true, underLeases = false),
      CommitMetadata.emptiedStaging(run, source, batch.app, Some(batch.seq)),
      "deletes",
      s"""{"run_id":"$run"}"""
    ).foreach { other =>
      withClue(other) {
        CommitMetadata.ofTheDeletion(other, run) shouldBe false
        // Nor for that of a deletion of whichever run, which a commit of either kind is.
        CommitMetadata.ofADeletion(other) shouldBe false
      }
    }
    CommitMetadata.ofADeletion(said) shouldBe true
    CommitMetadata.ofADeletion(
      CommitMetadata.deletion(RunId.generate(), source, sequence, RunKind.Erase)
    ) shouldBe true
    // And they are of no batch, no vacuum and no compaction.
    CommitMetadata.tableChangeOf(said, batch) shouldBe None
    CommitMetadata.ofTheVacuum(said, run) shouldBe false
    CommitMetadata.compactionOf(said, run) shouldBe None
  }

  test(
    "the commit of a compaction says its run, that it is one and how it compacted, and is of " +
      "no batch"
  ) {
    // ADR-0031 §1: of the source that asked for it and of the regular sequence of that source
    // in its layer, beside whose runs it is seen.
    val sequence = TxnAppId.of(source, Layer.Silver)
    val said = CommitMetadata.compaction(run, source, sequence, whole = false, underLeases = true)
    said shouldBe
      """{"run_id":"019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b","source_id":"sales.returns",""" +
      """"txn_app_id":"sales.returns/silver","table_change":"compaction","whole":false,""" +
      """"under_leases":true}"""
    TableChange.Compaction.name shouldBe "compaction"
    TableChange.parse("compaction") shouldBe Right(TableChange.Compaction)
    CommitMetadata.runOf(said) shouldBe Some(run)

    // It is found by its run, among the commits that its run made, with how it compacted: all
    // that the run says of it with its end but what the commit itself counts (P11.8 f).
    CommitMetadata.compactionOf(said, run) shouldBe
      Some(Compaction(whole = false, underLeases = true, commit = None))
    CommitMetadata.compactionOf(
      CommitMetadata.compaction(run, source, sequence, whole = true, underLeases = false),
      run
    ) shouldBe Some(Compaction(whole = true, underLeases = false, commit = None))
    CommitMetadata.compactionOf(said, RunId.generate()) shouldBe None
    // Not the commit of the rows of a batch of that run, nor one that changes its table for
    // it, nor what no line of the engine says.
    CommitMetadata.compactionOf(CommitMetadata(run, source, batch).text, run) shouldBe None
    CommitMetadata.compactionOf(
      CommitMetadata(run, source, batch, tableChange = Some(TableChange.ChangeData)).text,
      run
    ) shouldBe None
    CommitMetadata.compactionOf("the notes of an operator", run) shouldBe None
    // Nor one that says that it is a compaction of the run, and not how.
    Seq(
      """"table_change":"compaction"}""",
      """"table_change":"compaction","whole":false}""",
      """"table_change":"compaction","under_leases":true}""",
      """"table_change":"compaction","whole":"no","under_leases":true}"""
    ).foreach { rest =>
      withClue(s"$rest: ") {
        CommitMetadata.compactionOf(s"""{"run_id":"$run",$rest""", run) shouldBe None
      }
    }

    // And no batch takes it for a commit that changed its table for it, whatever its number:
    // a compaction that commits in the middle of a batch of its source is none of that batch's.
    Seq(1L, 42L).foreach { seq =>
      CommitMetadata.tableChangeOf(said, BatchId(sequence, BatchSeq.of(seq).value)) shouldBe None
    }
    CommitMetadata.planOf(said) shouldBe None
    CommitMetadata.sourceClockOf(said) shouldBe None
  }

  test("a commit that changes nothing says nothing of a schema") {
    CommitMetadata(run, source, batch, SchemaChange.Unchanged).text should not include "schema"
    SchemaChange.Unchanged.isEmpty shouldBe true
  }
  // ---------------------------------------------------------------------------------------------
  // The state of the sequence (ADR-0037 §1)
  // ---------------------------------------------------------------------------------------------

  private val plane = UUID.fromString("0bde0d73-51be-4a2a-a47a-c10d2258749e")
  private val reached = Json.obj("value" -> Json.fromString("2026-11-19T11:00:00Z"))
  private val range = CommitMetadata.State.Backfill(
    Instant.parse("2026-01-01T00:00:00Z"),
    Instant.parse("2026-03-01T00:00:00.000001Z"),
    36.hours,
    complete = false
  )

  test("a commit says the state of its sequence after its batch last, under a name of its own") {
    val state = CommitMetadata.State(plane, Some(reached))
    CommitMetadata(run, source, batch, state = Some(state)).text shouldBe
      s"""{"run_id":"$run","source_id":"sales.returns","txn_app_id":"sales.returns/bronze",""" +
      s""""batch_seq":42,"state":{"format":1,"control_plane":"$plane",""" +
      """"after":{"watermark":{"value":"2026-11-19T11:00:00Z"}}}}"""
    // A sequence with no watermark says so, and not nothing.
    CommitMetadata(run, source, batch, state = Some(CommitMetadata.State(plane, None))).text should
      endWith(s""","state":{"format":1,"control_plane":"$plane","after":{"watermark":null}}}""")
    // What a commit said before is said as it was, by one that says no state.
    CommitMetadata(run, source, batch).text should not include "state"
  }

  test("the commit of a chunk says its backfill, and whether the chunk ends its range") {
    val state = CommitMetadata.State(plane, Some(reached), Some(range))
    CommitMetadata(run, source, batch, state = Some(state)).text should endWith(
      s""","state":{"format":1,"control_plane":"$plane",""" +
        """"after":{"watermark":{"value":"2026-11-19T11:00:00Z"},"complete":false},""" +
        """"backfill":{"from":"2026-01-01T00:00:00Z","to":"2026-03-01T00:00:00.000001Z",""" +
        """"chunk_ms":129600000}}}"""
    )
    // A chunk is a number of whole milliseconds, as a backfill is created with.
    an[IllegalArgumentException] shouldBe thrownBy(range.copy(chunk = 1500.micros))
    an[IllegalArgumentException] shouldBe thrownBy(range.copy(chunk = 0.millis))
  }

  test("the state that a commit says is read back as it was said") {
    Seq(
      CommitMetadata.State(plane, None),
      CommitMetadata.State(plane, Some(reached)),
      CommitMetadata.State(plane, Some(reached), Some(range)),
      CommitMetadata.State(plane, Some(reached), Some(range.copy(complete = true)))
    ).foreach { state =>
      CommitMetadata.stateOf(CommitMetadata(run, source, batch, state = Some(state)).text) shouldBe
        Some(state)
    }
    // Beside everything else that a commit says.
    val whole = CommitMetadata(
      run,
      source,
      batch,
      SchemaChange.Unchanged.copy(missing = Vector("note")),
      sourceClock = Some(Instant.parse("2026-11-19T11:00:00Z")),
      state = Some(CommitMetadata.State(plane, Some(reached)))
    ).text
    CommitMetadata.stateOf(whole) shouldBe Some(CommitMetadata.State(plane, Some(reached)))
    CommitMetadata.runOf(whole) shouldBe Some(run)
  }

  test("no state is made of a commit that says none, another format, or a part of one") {
    def saying(state: String): String =
      s"""{"run_id":"$run","source_id":"sales.returns","txn_app_id":"sales.returns/bronze",""" +
        s""""batch_seq":42,"state":$state}"""
    val after = """"after":{"watermark":null}"""
    val backfill =
      """"backfill":{"from":"2026-01-01T00:00:00Z","to":"2026-03-01T00:00:00Z","chunk_ms":1000}"""
    CommitMetadata.stateOf(saying(s"""{"format":1,"control_plane":"$plane",$after}""")) shouldBe
      Some(CommitMetadata.State(plane, None))
    Seq(
      // Said by a commit that says no state, by one of before, and by another writer.
      CommitMetadata(run, source, batch).text,
      "",
      "epoch=3",
      // Another format, which this version does not know how to read.
      saying(s"""{"format":2,"control_plane":"$plane",$after}"""),
      saying(s"""{"control_plane":"$plane",$after}"""),
      // No control plane, or none that is an identity.
      saying(s"""{"format":1,$after}"""),
      saying(s"""{"format":1,"control_plane":"this one",$after}"""),
      // Nothing of what comes after the batch: a state that says no watermark says null.
      saying(s"""{"format":1,"control_plane":"$plane"}"""),
      saying(s"""{"format":1,"control_plane":"$plane","after":{}}"""),
      // A backfill that does not say whether the chunk ends it, and one said by halves.
      saying(s"""{"format":1,"control_plane":"$plane",$after,$backfill}"""),
      saying(
        s"""{"format":1,"control_plane":"$plane","after":{"watermark":null,"complete":true},""" +
          """"backfill":{"from":"2026-01-01T00:00:00Z","chunk_ms":1000}}"""
      ),
      saying(
        s"""{"format":1,"control_plane":"$plane","after":{"watermark":null,"complete":true},""" +
          """"backfill":{"from":"2026-01-01T00:00:00Z","to":"then","chunk_ms":1000}}"""
      ),
      saying(
        s"""{"format":1,"control_plane":"$plane","after":{"watermark":null,"complete":true},""" +
          """"backfill":{"from":"2026-01-01T00:00:00Z","to":"2026-03-01T00:00:00Z","chunk_ms":0}}"""
      ),
      // And whether a range is read whole, said of no backfill.
      saying(
        s"""{"format":1,"control_plane":"$plane","after":{"watermark":null,"complete":true}}"""
      ),
      // A number in quotes, an identity that is not written as one is, and a chunk that is no
      // length of time that can be held: none of them is as a commit of the engine says it.
      saying(s"""{"format":"1","control_plane":"$plane",$after}"""),
      saying(s"""{"format":1.5,"control_plane":"$plane",$after}"""),
      saying(s"""{"format":1,"control_plane":"1-1-1-1-1",$after}"""),
      saying(s"""{"format":1,"control_plane":"${plane.toString.toUpperCase}",$after}"""),
      saying(
        s"""{"format":1,"control_plane":"$plane","after":{"watermark":null,"complete":"true"},""" +
          backfill + "}"
      ),
      saying(
        s"""{"format":1,"control_plane":"$plane","after":{"watermark":null,"complete":true},""" +
          """"backfill":{"from":"2026-01-01T00:00:00Z","to":"2026-03-01T00:00:00Z","chunk_ms":"1000"}}"""
      ),
      saying(
        s"""{"format":1,"control_plane":"$plane","after":{"watermark":null,"complete":true},""" +
          """"backfill":{"from":"2026-01-01T00:00:00Z","to":"2026-03-01T00:00:00Z",""" +
          s""""chunk_ms":${Long.MaxValue}}}"""
      )
    ).foreach(text => withClue(text)(CommitMetadata.stateOf(text) shouldBe None))
  }

  test("the state as the LogStore is given it is in the text of the commit that says it, whole") {
    // What the commit of a batch is held to (`BatchWrite.Held`) is given apart from what the
    // write tells Delta to say, and is looked for in it as it is written.
    Seq(
      CommitMetadata.State(plane, None),
      CommitMetadata.State(plane, Some(reached)),
      CommitMetadata.State(
        plane,
        Some(Json.obj("value" -> Json.fromString("a \"b\" \\ c\nd \u00f1 €"))),
        Some(
          CommitMetadata.State.Backfill(
            Instant.parse("2026-01-01T00:00:00Z"),
            Instant.parse("2026-03-01T00:00:00Z"),
            1.day,
            complete = true
          )
        )
      )
    ).foreach { state =>
      state.said should startWith(""""state":{"format":1,"control_plane":""")
      CommitMetadata(run, source, batch, state = Some(state)).text should endWith(state.said + "}")
    }
  }

  test(
    "a change of the schema that does not fit in what is read of a commit is said by its " +
      "counts, and the commit says that it is trimmed"
  ) {
    // What a commit says of the schema that its rows change has no limit, and what is read of a
    // commit has one. So a list that does not fit gives way to how many it has of each, and
    // nothing else of the commit does: its run, its batch, what it counted and the state of its
    // sequence are whole, and read back (ADR-0037 §1).
    val state = CommitMetadata.State(plane, Some(reached))
    val asked = Instant.parse("2026-12-02T12:00:00.123456Z")
    def changing(columns: Int) = CommitMetadata(
      run,
      source,
      batch,
      SchemaChange(
        added =
          Vector.tabulate(columns)(n => StructField(f"a_column_of_the_source_$n%05d", StringType)),
        widened = Vector(SchemaChange.Widening("qty", IntegerType, LongType)),
        rescued = Vector("extra", "other"),
        missing = Vector.tabulate(columns)(n => f"a_column_of_another_source_$n%05d"),
        rescuedData = true,
        within = SchemaChange.Within(
          added = Vector(
            SchemaChange.Within.Added(
              SchemaChange.Inside("s", Vector(SchemaChange.Step.Field("a"))),
              StringType
            )
          ),
          widened = Vector.empty,
          rescued = Vector.empty,
          missing = Vector(
            SchemaChange.Inside("s", Vector(SchemaChange.Step.Field("b"))),
            SchemaChange.Inside("s", Vector(SchemaChange.Step.Field("c")))
          )
        ),
        retyped = Vector(SchemaChange.Widening("code", StringType, IntegerType)),
        ofTheRead = Vector("_source_file")
      ),
      sourceClock = Some(asked),
      plan = Some("0f" * 32),
      late = Some(CommitMetadata.Late(rows = 7, asOfVersion = 3)),
      state = Some(state)
    )

    // One that fits is said whole, and says nothing of being trimmed.
    val whole = changing(100)
    whole.said shouldBe whole
    whole.said.schema.trimmed shouldBe false
    val listed = StoredJson.parse(whole.text).value.hcursor.downField("schema")
    listed.downField("added").values.value should have size 100
    listed.downField("trimmed").failed shouldBe true
    listed.downField("counts").failed shouldBe true

    // One that does not is said by its counts: no list, and a field that says so.
    val long = changing(1000)
    long.schema.json.noSpaces.length should be > 64 * 1024
    long.said.schema shouldBe long.schema.byItsCounts
    long.said.schema.trimmed shouldBe true
    long.text.length should be < 2048
    val read = StoredJson.parse(long.text).value.hcursor
    read.downField("schema").focus.value.noSpaces shouldBe
      """{"trimmed":true,"counts":{"added":1000,"widened":1,"rescued":2,"missing":1000,""" +
      """"within":{"added":1,"widened":0,"rescued":0,"missing":2},"retyped":1,"of_the_read":1},""" +
      """"rescued_data_added":true}"""
    // Everything else, as a commit that fits says it, in its order.
    long.text shouldBe whole.text.replace(
      whole.schema.json.noSpaces,
      long.schema.byItsCounts.json.noSpaces
    )
    read.get[String]("run_id").value shouldBe run.toString
    read.get[String]("source_id").value shouldBe source.value
    read.get[String]("txn_app_id").value shouldBe batch.app.value
    read.get[Long]("batch_seq").value shouldBe 42L
    CommitMetadata.runOf(long.text) shouldBe Some(run)
    CommitMetadata.sourceClockOf(long.text) shouldBe Some(asked)
    CommitMetadata.planOf(long.text) shouldBe Some("0f" * 32)
    CommitMetadata.lateOf(long.text) shouldBe Some(CommitMetadata.Late(7, 3))
    CommitMetadata.stateOf(long.text) shouldBe Some(state)
    long.text should endWith(state.said + "}")

    // A person is told the same as the commit says: how many, and that the names are not there,
    // and never that nothing changed.
    long.said.schema.summary shouldBe
      "added 1001; widened 1; retyped 1; rescued 2; missing 1002; _rescued_data added; " +
      "1 of the read added (how many columns and fields within columns, and not which: the " +
      "list of them is longer than a commit says whole, and its commit says the same)"
    long.said.schema.isEmpty shouldBe false

    // Said by its counts already, it is said so whatever its length.
    val short = changing(1).copy(schema = changing(1).schema.byItsCounts)
    short.said shouldBe short
    StoredJson
      .parse(short.text)
      .value
      .hcursor
      .downField("schema")
      .get[Boolean]("trimmed")
      .value shouldBe
      true
  }

  test("a commit whose state is more than is read of one says no state that is read") {
    // The state is never trimmed. One that is not read back as it was said is a commit that the
    // write of a batch refuses before it commits (`BatchWrite`): a watermark nested deeper than
    // a commit is read to, or longer than one is read for, which no connector of the engine has.
    val deep = (1 to 8).foldLeft(Json.fromInt(1))((inner, _) => Json.obj("in" -> inner))
    val nested = CommitMetadata.State(plane, Some(deep))
    CommitMetadata.stateOf(CommitMetadata(run, source, batch, state = Some(nested)).text) shouldBe
      None
    val long = CommitMetadata.State(plane, Some(Json.obj("value" -> Json.fromString("w" * 70000))))
    CommitMetadata.stateOf(CommitMetadata(run, source, batch, state = Some(long)).text) shouldBe
      None
  }

  test("a commit says a dollar by its number, so that no setting has a reference in what it says") {
    // What a `MERGE` says of itself is a setting of its session, and Spark reads a setting with
    // the value of what it has as a reference, a dollar and a name in braces, put in its place
    // (`DeltaMergeContractSpec`): a commit that had one would say another text than it was
    // given. A text of JSON may write any character by its number, and whoever reads the text
    // reads the character.
    val dollar = "$"
    val reference = dollar + "{system:java.version}"
    val state = CommitMetadata.State(plane, Some(Json.obj("value" -> Json.fromString(reference))))
    val added =
      SchemaChange.Unchanged.copy(added = Vector(StructField(s"price_in_$dollar", IntegerType)))
    val commit = CommitMetadata(run, source, batch, schema = added, state = Some(state))

    commit.text should not include dollar
    commit.text should include("\\u0024{system:java.version}")
    commit.text should include("price_in_\\u0024")
    // It is read back as it was said, and the state as the LogStore is given it is in it.
    CommitMetadata.stateOf(commit.text).value shouldBe state
    state.said should not include dollar
    commit.text should endWith(state.said + "}")
    StoredJson
      .parse(commit.text)
      .value
      .hcursor
      .downField("schema")
      .downField("added")
      .downArray
      .get[String]("name")
      .value shouldBe s"price_in_$dollar"

    // And the commits that say no batch, which a session says for a statement too.
    val by = TxnAppId.of(source, Layer.Bronze)
    Seq(
      CommitMetadata.compaction(run, source, by, whole = true, underLeases = false),
      CommitMetadata.vacuum(run, source, by),
      CommitMetadata.deletion(run, source, by, RunKind.Erase),
      CommitMetadata.emptiedStaging(run, source, by, None)
    ).foreach(_ should not include dollar)
  }
}
