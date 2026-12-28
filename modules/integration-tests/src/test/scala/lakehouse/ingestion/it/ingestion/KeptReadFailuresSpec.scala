package lakehouse.ingestion.it.ingestion

import java.time.{Clock, ZoneOffset}
import java.util.concurrent.ConcurrentHashMap

import io.circe.Json
import lakehouse.ingestion.core.config.Read.{Obj, Result}
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.connector._
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.files.{FileSourceConnector, Landing}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, IngestionService}
import org.apache.spark.sql.functions.{col, udf}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a connector says of a failure of its rows holds wherever a run goes over them
 * (`SourceConnector.failure`, ADR-0022): for a read that is held apart from its source too
 * (`ReadResult.Kept`), whose rows may be made only as they are counted and as they are written.
 * It is so of what a run into Silver reads: a range of the versions of Bronze, which Delta may
 * refuse only then (ADR-0028 §2).
 *
 * The source of these tests is one whose rows break when it is told to, by a failure of its own.
 */
final class KeptReadFailuresSpec extends AnyFunSuite with Matchers with IngestionSuite {

  import KeptReadFailuresSpec._

  private def breakingSource(): Source = {
    val id = newSourceId().value
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector: { type: breaking }
           |load: { mode: full }
           |targets: { bronze: { table: bronze/${id.replace('.', '/')} } }
           |""".stripMargin,
        ConnectorRegistry(new BreakingConnector).kinds
      )
      .value
      .value
  }

  /** The ledger asks the plans of the source of these tests and of files. */
  override protected def connectors: ConnectorRegistry =
    ConnectorRegistry(new FileSourceConnector(new Landing(landingRoot)), new BreakingConnector)

  private def breaking(hooks: FaultHooks = FaultHooks.Off) =
    new IngestionService(
      database,
      ConnectorRegistry(new BreakingConnector),
      spark,
      lakeRoot,
      timing,
      retries,
      Clock.fixed(Now, ZoneOffset.UTC),
      hooks
    )

  private def failed(outcome: Outcome): (FailureClass, String) = outcome match {
    case Outcome.Failed(_, failure, message) => failure -> message
    case other => fail(s"the run did not fail: $other")
  }

  test("a read that is kept and whose rows do not break is written, as any other") {
    val source = breakingSource()

    ingested(launch(source, breaking())).counts.rowsWritten shouldBe Some(Rows)
  }

  test("a failure of the rows of a read that is kept, as they are counted, is its connector's") {
    val source = breakingSource()
    Breaks.as(source.id, Break.Known)

    val (failure, message) = failed(launch(source, breaking()))

    failure shouldBe FailureClass.Permanent
    message should include(SaidByTheConnector)
    tableIsThere(source) shouldBe false
  }

  test("and so is one as they are written, after they were counted") {
    val source = breakingSource()
    val afterCounts = hookAt(FaultPoint.AfterCounts)(_ => Breaks.as(source.id, Break.Known))

    val (failure, message) = failed(launch(source, breaking(afterCounts)))

    failure shouldBe FailureClass.Permanent
    message should include(SaidByTheConnector)
    // The table was made for the batch before its write, and no commit of it has a row.
    nothingWrittenTo(source) shouldBe true
  }

  test("a failure that its connector does not know for its source's is let through as it is") {
    val source = breakingSource()
    Breaks.as(source.id, Break.NotKnown)

    val (failure, message) = failed(launch(source, breaking()))

    // Nothing classified it: a mistake of the application, and no word of the connector.
    failure shouldBe FailureClass.Internal
    message should not include SaidByTheConnector
    tableIsThere(source) shouldBe false
  }
}

object KeptReadFailuresSpec {

  /** How many rows a batch of the source has. */
  private val Rows = 3L

  private val SaidByTheConnector = "the source of these tests broke, as it was told to"

  /** How the rows of a source break. */
  sealed trait Break

  object Break {

    /** By a failure that the connector knows for its source's. */
    case object Known extends Break

    /** By one that it does not. */
    case object NotKnown extends Break
  }

  /** The failure of the source, as its connector knows it. */
  final class BrokeAsTold extends RuntimeException("the rows broke")

  /** Which sources break, and how: of the whole JVM, as the tasks that read their rows are. */
  object Breaks {
    private val breaking = new ConcurrentHashMap[String, Break]

    def as(source: SourceId, break: Break): Unit = { breaking.put(source.value, break); () }

    def of(source: String): Option[Break] = Option(breaking.get(source))
  }

  final case class Breaking() extends ConnectorConfig {
    override def kind: String = BreakingKind.name
    override def canonical: Json = Json.obj()
    override def origin: Seq[String] = Nil
  }

  object BreakingKind extends ConnectorKind {
    override val name = "breaking"
    override val loads: Set[Load.Mode] = Set(Load.Mode.Full)
    override def read(section: Obj): Result[ConnectorConfig] =
      section.orElse("unused", 0)(_.integer(0, 0)).map(_ => Breaking())
  }

  /**
   * One batch of `Rows` numbers, held apart from its source as a connector says so
   * (`ReadResult.Kept`), and made when they are asked for: each row breaks then, if its source
   * is told to.
   */
  final class BreakingConnector extends SourceConnector[Breaking] {

    override val kind: ConnectorKind = BreakingKind

    override def plan(source: Source, config: Breaking, context: PlanContext): Option[Json] =
      Option.when(context.watermark.isEmpty)(Json.obj("version" -> Json.fromInt(1)))

    override def read(
        source: Source,
        config: Breaking,
        plan: Json,
        context: ReadContext
    ): ReadResult = {
      val name = source.id.value
      val unlessItBreaks = udf { (id: Long) =>
        Breaks.of(name) match {
          case Some(Break.Known) => throw new BrokeAsTold
          case Some(Break.NotKnown) => throw new UnsupportedOperationException("something else")
          case None => true
        }
      }.asNondeterministic()
      ReadResult.Kept(
        context.spark.range(0L, Rows).toDF("id").filter(unlessItBreaks(col("id"))),
        unparsed = None,
        // Nothing is kept apart from the source: there is nothing to let go.
        letGo = () => ()
      )
    }

    override def progress(source: Source, config: Breaking, plan: Json): Progress =
      Progress(watermark = Some(Json.fromInt(1)), files = None)

    override def failure(
        source: Source,
        config: Breaking,
        error: Throwable
    ): Option[RunFailedException] =
      Option.when(
        Iterator.iterate(error)(_.getCause).takeWhile(_ != null).exists(_.isInstanceOf[BrokeAsTold])
      )(RunFailedException.permanent(SaidByTheConnector, error))
  }
}
