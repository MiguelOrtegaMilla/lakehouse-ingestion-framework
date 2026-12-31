package lakehouse.ingestion.engine

import java.io.{FileNotFoundException, IOException}
import java.nio.file.Files
import java.sql.{SQLException, SQLTransientConnectionException}

import io.delta.exceptions.{
  ConcurrentAppendException,
  ConcurrentDeleteDeleteException,
  ConcurrentDeleteReadException,
  ConcurrentTransactionException,
  ConcurrentWriteException,
  MetadataChangedException,
  ProtocolChangedException
}
import lakehouse.ingestion.core.config.{PathTableLocator, RelativePath, RootUri, SourceId}
import lakehouse.ingestion.core.control.{FailureClass, Layer, TxnAppId}
import lakehouse.ingestion.engine.delta.SequenceStates
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.logstore.coordination.CoordinationSchemaException.State.{
  Behind,
  Missing,
  Newer
}
import lakehouse.ingestion.logstore.coordination.{
  CoordinationSchemaException,
  TableUri,
  WriterEpoch
}
import lakehouse.ingestion.logstore.{
  CommitMissingException,
  CommitPublicationPendingException,
  EpochNotInForceException,
  NotSaidException,
  RegistrationChangedException,
  StaleRegistrationException,
  TableChangedSinceBaseException,
  TableIdentity,
  TableNotRegisteredException,
  TableTaintedException,
  UncoordinatedWriteException,
  UnpublishableCommitException
}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.SparkException
import org.scalatest.{EitherValues, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the classifier makes of a failure that reaches the end of a run, by the failures
 * themselves: the types of the LogStore and of Delta, and failures of SQL as the driver gives
 * them, wrapped as the LogStore and Spark wrap them. That a real table, a real Delta and a real
 * database give them so is held apart (`FailureClassesSpec`).
 */
final class FailuresSpec extends AnyFunSuite with Matchers with OptionValues with EitherValues {

  private val table: TableUri = {
    val directory = Files.createTempDirectory("failures-spec")
    directory.toFile.deleteOnExit()
    TableIdentity.of(new Path(directory.toUri), FileSystem.getLocal(new Configuration()))
  }

  /** A failure of a job of Spark, as a write gives one. */
  private def inAJob(cause: Throwable): Throwable =
    new SparkException("Job aborted due to stage failure", cause)

  /** What the LogStore makes of a failure of its own database. */
  private def ofTheCoordinationStore(cause: SQLException): IOException =
    new IOException(s"coordination store: cannot claim a version: ${cause.getMessage}", cause)

  private def classOf(error: Throwable): FailureClass = Failures.classify(error).value.failure

  test("a failure that says its class keeps it, whatever it is wrapped in") {
    val classed = RunFailedException.permanent("the plan is not one that this application reads")
    Failures.classify(classed).value shouldBe theSameInstanceAs(classed)
    Failures.classify(inAJob(new RuntimeException("wrapped", classed))).value shouldBe
      theSameInstanceAs(classed)
  }

  test("a table that the LogStore refuses is a permanent failure that says the LogStore's words") {
    Seq(
      new TableTaintedException(table, "an uncoordinated commit at version 3"),
      new TableNotRegisteredException(table),
      new StaleRegistrationException(table, "the registry has version 7"),
      new UncoordinatedWriteException(table, 4L, "a commit that this protocol did not make"),
      new CommitMissingException(table, 2L),
      new UnpublishableCommitException(table, 5L, "/lake/_delta_log/_tmp/5.json.x"),
      new CoordinationSchemaException(Behind, "the coordination schema is at version 2, not 4")
    ).foreach { refusal =>
      withClue(refusal.getClass.getSimpleName) {
        Seq(refusal, inAJob(refusal)).foreach { error =>
          val classed = Failures.classify(error).value
          classed.failure shouldBe FailureClass.Permanent
          classed.getMessage should startWith("the LogStore refused a table of the run")
          classed.getMessage should include(refusal.getMessage.linesIterator.next())
          classed.getCause shouldBe theSameInstanceAs(error)
        }
      }
    }
  }

  test("what the LogStore says of a write that it did not coordinate, and of its own schema") {
    Failures
      .classify(new UncoordinatedWriteException(table, 4L, "found"))
      .value
      .getMessage should include("tainted by it")
    Failures
      .classify(new CoordinationSchemaException(Missing, "the schema is missing"))
      .value
      .getMessage should include("the command migrate")
  }

  test("a table that the registry does not know, or knows otherwise, is told its command whole") {
    def said(refusal: Throwable): String = Failures.classify(refusal).value.getMessage
    val refused = "the LogStore refused a table of the run, and running again does not mend it: "
    val asked = s"--table ${table.value} --profile <file> --password <reference> --reason <text>"

    said(new TableNotRegisteredException(table)) shouldBe refused +
      s"${table.value} is not a coordinated table: it was not created through this LogStore " +
      "and has not been adopted, or this is not the path it is registered under. Once what is " +
      "at that path has been looked at, and its writers are stopped, a table that the engine " +
      s"made is given to the LogStore with: lakehouse-ingestion maintain-table adopt $asked. " +
      "Nothing was committed to it"

    said(new StaleRegistrationException(table, "the registry has version 7")) shouldBe refused +
      s"${table.value} is being written from an earlier version than its registry knows: the " +
      "registry has version 7. If the table was deleted and created again, reset its registry " +
      "first. If the table is gone, and is to be made again, its registry is reset with: " +
      s"lakehouse-ingestion maintain-table reset $asked. If it is there, with a log that was " +
      "cut short, it is adopted again as it stands, once its log has been looked at, with " +
      "readopt in place of reset. Nothing was committed to it"

    // A table that was made through the LogStore and is gone is told the same two ways.
    said(new CommitMissingException(table, 2L)) shouldBe refused +
      s"version 2 of ${table.value} is committed and acknowledged, and its file is not in the " +
      "log: it was deleted, or this is not the storage its writers use. If the table was " +
      "dropped, reset its registry. If the table is gone, and is to be made again, its " +
      s"registry is reset with: lakehouse-ingestion maintain-table reset $asked. If it is " +
      "there, with a log that was cut short, it is adopted again as it stands, once its log " +
      "has been looked at, with readopt in place of reset. Nothing was committed to it"

    // And a commit whose bytes are gone, which an adoption of the table as it stands frees.
    said(new UnpublishableCommitException(table, 5L, "/lake/_delta_log/.tmp/5.json.x")) shouldBe
      refused + s"version 5 of ${table.value} is committed, and its temporary file " +
      "/lake/_delta_log/.tmp/5.json.x no longer exists: the commit cannot be published, and " +
      "an operator has to resolve its entry. Once its log has been looked at and is right, " +
      s"it is adopted again with: lakehouse-ingestion maintain-table readopt $asked. Nothing " +
      "was committed to it"
  }

  test("migrate is the way on for a coordination schema missing or behind, and not for a newer") {
    def said(state: CoordinationSchemaException.State, message: String): String =
      Failures.classify(new CoordinationSchemaException(state, message)).value.getMessage
    val refused = "the LogStore refused a table of the run, and running again does not mend it: "
    // One period between what the LogStore says and what follows it, which each ends with.
    said(
      Missing,
      "the coordination schema is missing or ingest_coordination cannot read it. Apply the " +
        "migrations of delta-pg-logstore, as the migrator role."
    ) shouldBe refused + "the coordination schema is missing or ingest_coordination cannot " +
      "read it. Apply the migrations of delta-pg-logstore, as the migrator role. The schema is " +
      "brought to its version by the command migrate. Nothing was committed to it"
    said(
      Behind,
      "the coordination schema is at version 5, and this LogStore needs version 6. Apply the " +
        "migrations of delta-pg-logstore."
    ) shouldBe refused + "the coordination schema is at version 5, and this LogStore needs " +
      "version 6. Apply the migrations of delta-pg-logstore. The schema is brought to its " +
      "version by the command migrate. Nothing was committed to it"
    // A migration changes nothing of a schema that is newer, and the LogStore says what does.
    said(
      Newer,
      "the coordination schema is at version 7, and this LogStore was built for version 6: it " +
        "is older than the database. Run the version of the application that the schema was " +
        "migrated for."
    ) shouldBe refused + "the coordination schema is at version 7, and this LogStore was built " +
      "for version 6: it is older than the database. Run the version of the application that " +
      "the schema was migrated for. Nothing was committed to it"
  }

  test("what the LogStore says passes once the transaction starts again, passes") {
    Seq(
      new RegistrationChangedException(table),
      new CommitPublicationPendingException(table, 6L, new IOException("the link failed"))
    ).foreach { error =>
      withClue(error.getClass.getSimpleName) {
        classOf(error) shouldBe FailureClass.Transient
        classOf(inAJob(error)) shouldBe FailureClass.Transient
      }
    }
  }

  test("a commit that the LogStore refuses for its base is a conflict, which may pass") {
    // What a write that names its base takes in itself (ADR-0026); one that reaches the end of
    // the run without that is tried again by the run, as a conflict of Delta is.
    val refused = new TableChangedSinceBaseException(table, 7L, base = 5L, changedAt = 6L)
    Seq(refused, inAJob(refused)).foreach { error =>
      val known = Failures.classify(error).value
      known.failure shouldBe FailureClass.Conflict
      known.getMessage should startWith(
        "another writer changed the schema or the protocol of a table after a write of the run " +
          "was shaped against it: version 7 of"
      )
    }
  }

  test("a commit that the LogStore refuses for the state that it does not say is a mistake") {
    // Of the application, as a count that does not agree (ADR-0032): no run after it passes
    // until it is mended, and nothing of the batch reached its table (ADR-0037 §1).
    val refused = new NotSaidException(
      table,
      7L,
      """"state":{"format":1}""",
      "what its commitInfo says of the commit (userMetadata) does not have it"
    )
    Seq(refused, inAJob(refused)).foreach { error =>
      val known = Failures.classify(error).value
      known.failure shouldBe FailureClass.Internal
      known.getMessage should startWith(
        "a commit of the run does not say the state of its sequence as the run gave it: " +
          "version 7 of"
      )
      known.getMessage should include("Nothing of it was committed, and the batch stays planned")
      known.getMessage should include("abandon-batch")
    }
  }

  test("the LogStore is looked at before the failure of SQL that it wraps") {
    val wrapped = new CoordinationSchemaException(
      Missing,
      "the coordination schema cannot be read",
      new SQLException("connection refused", "08001")
    )
    classOf(wrapped) shouldBe FailureClass.Permanent
  }

  test("the conflicts of Delta are of the classes of ADR-0010, a change of schema of ADR-0025") {
    Seq(
      new ConcurrentAppendException("files were added") -> FailureClass.Conflict,
      new ConcurrentDeleteReadException("files read were removed") -> FailureClass.Conflict,
      new ConcurrentDeleteDeleteException("files were removed twice") -> FailureClass.Conflict,
      new ConcurrentWriteException("another write") -> FailureClass.Conflict,
      new MetadataChangedException("the metadata changed") -> FailureClass.Conflict,
      new ProtocolChangedException("the protocol changed") -> FailureClass.Conflict,
      new ConcurrentTransactionException("the same appId") -> FailureClass.Permanent
    ).foreach { case (conflict, expected) =>
      withClue(conflict.getClass.getSimpleName) {
        classOf(conflict) shouldBe expected
        classOf(inAJob(conflict)) shouldBe expected
        Failures.classify(conflict).value.getMessage should include(conflict.getMessage)
      }
    }
  }

  test("a failure of SQL that nothing wraps is the control plane's, by its state") {
    Seq(
      "08006" -> FailureClass.Transient,
      "57P01" -> FailureClass.Transient,
      "40001" -> FailureClass.Transient,
      "53300" -> FailureClass.Transient,
      "28P01" -> FailureClass.Permanent,
      "42501" -> FailureClass.Permanent,
      "42P01" -> FailureClass.Permanent
    ).foreach { case (state, expected) =>
      withClue(state) {
        val classed = Failures.classify(new SQLException("the server said so", state)).value
        classed.failure shouldBe expected
        classed.getMessage shouldBe
          s"the run could not go on with its control plane: the server said so (SQLState $state)"
      }
    }
  }

  test("a failure of SQL inside a failure of I/O is the coordination database's") {
    val cut = new SQLException("An I/O error occurred while sending to the backend.", "08006")
    Seq(ofTheCoordinationStore(cut), inAJob(ofTheCoordinationStore(cut))).foreach { error =>
      val classed = Failures.classify(error).value
      classed.failure shouldBe FailureClass.Transient
      classed.getMessage should startWith(
        "the LogStore could not have a commit of the run coordinated by its database"
      )
      classed.getMessage should include("(SQLState 08006)")
    }
    classOf(ofTheCoordinationStore(new SQLException("permission denied", "42501"))) shouldBe
      FailureClass.Permanent
  }

  test("a pool that timed out is classified by what the database said to its attempt") {
    val refused = new SQLException("password authentication failed for user", "28P01")
    classOf(new SQLTransientConnectionException("pool timed out", "08001", refused)) shouldBe
      FailureClass.Permanent
  }

  test(
    "a copy of rows that Spark kept and that a read finds no longer there, as with the executor " +
      "that had it, passes, whatever it is wrapped in, and says which block is gone"
  ) {
    val gone = new SparkException(
      "[CHECKPOINT_RDD_BLOCK_ID_NOT_FOUND] Checkpoint block rdd_7_0 not found! Either the " +
        "executor that originally checkpointed this partition is no longer alive, or the " +
        "original RDD is unpersisted."
    )
    Seq(gone, inAJob(gone), new RuntimeException("the write failed", inAJob(gone))).foreach {
      error =>
        withClue(error.toString) {
          val classed = Failures.classify(error).value
          classed.failure shouldBe FailureClass.Transient
          classed.getMessage should include("Spark found no block rdd_7_0 of it")
          classed.getMessage should include("The batch stays planned")
        }
    }
    // A copy whose block Spark names otherwise passes all the same.
    classOf(new SparkException("Checkpoint block of a partition not found")) shouldBe
      FailureClass.Transient
    // And a failure that says its class keeps it.
    classOf(RunFailedException.permanent("said", gone)) shouldBe FailureClass.Permanent
  }

  test(
    "the storage of a table that failed under a saved state passes, after the LogStore and " +
      "its database, which the same read and the same commit go through"
  ) {
    val orders = TxnAppId.of(SourceId.parse("shop.orders").value, Layer.Bronze)
    val at = new PathTableLocator(RootUri.parse("file:///lake").value)
      .locate(RelativePath.parse("bronze/orders").value)
    def under(saying: Boolean, cause: Throwable): Throwable =
      new SequenceStates.StorageFailedException(at, orders, saying, cause)
    // As Kernel gives a file of the log that it could not read: its own failure around it.
    val notRead = new IllegalStateException("kernel", new FileNotFoundException("00001.json"))

    val read = Failures.classify(under(saying = false, notRead)).value
    read.failure shouldBe FailureClass.Transient
    read.getMessage should startWith(
      s"what the table at ${at.uri} has saved of the state of shop.orders/bronze could not be read"
    )
    read.getMessage should include("(java.io.FileNotFoundException)")
    read.getMessage should not include "00001.json"
    val said = Failures.classify(inAJob(under(saying = true, notRead))).value
    said.failure shouldBe FailureClass.Transient
    said.getMessage should include("the table may have the state, or not")

    // What the LogStore refused, and what its database failed with, are what they are.
    classOf(
      under(saying = false, new RuntimeException(new CommitMissingException(table, 2L)))
    ) shouldBe
      FailureClass.Permanent
    val denied = ofTheCoordinationStore(new SQLException("permission denied", "42501"))
    classOf(under(saying = true, new RuntimeException(denied))) shouldBe FailureClass.Permanent
    // As Kernel gives a failure of the database of the LogStore under a read of its log, and
    // under its commit: each a failure of I/O around that of SQL, inside what Kernel throws.
    val noAnswer = new SQLTransientConnectionException("the pool timed out", "08001")
    Seq(
      new java.io.UncheckedIOException("Failed to list", ofTheCoordinationStore(noAnswer)),
      new RuntimeException("retries", new RuntimeException(ofTheCoordinationStore(noAnswer)))
    ).foreach { kernel =>
      val classed = Failures.classify(under(saying = false, kernel)).value
      classed.failure shouldBe FailureClass.Transient
      classed.getMessage should startWith(
        "the LogStore could not have a commit of the run coordinated by its database"
      )
    }
  }

  test("what nothing knows has no class: a mistake, or a failure of I/O of its own") {
    Seq(
      new IllegalStateException("a mistake of the application"),
      new IOException("No space left on device"),
      new FileNotFoundException("/lake/bronze/part-0001.parquet"),
      inAJob(new IOException("Stream closed")),
      new OutOfMemoryError("Java heap space")
    ).foreach { error =>
      withClue(error.toString) {
        Failures.classify(error) shouldBe None
      }
    }
  }

  test("a commit refused for its epoch has no class, and is found in whatever wraps it") {
    // ADR-0019: it says that the lease of the run is another's. The run stops, and is not
    // tried again, which a failure with a class that passes would be.
    val refused = new EpochNotInForceException(
      table,
      7L,
      WriterEpoch(s"compaction:${table.value}", 3L),
      Some(4L),
      ofAnotherKey = false
    )
    Failures.outOfTurn(refused) shouldBe Some(refused)
    Failures.outOfTurn(inAJob(refused)) shouldBe Some(refused)
    Failures.outOfTurn(new RuntimeException("an OPTIMIZE failed", inAJob(refused))) shouldBe
      Some(refused)
    Failures.classify(inAJob(refused)) shouldBe None

    Failures.outOfTurn(new IOException("Stream closed")) shouldBe None
    Failures.outOfTurn(new SQLException("connection lost", "08006")) shouldBe None
  }

  test("a fatal error of the JVM is never known, even around a failure that has a class") {
    val fatal = new OutOfMemoryError("Java heap space")
    fatal.initCause(new SQLException("connection lost", "08006"))
    Failures.Known.unapply(fatal) shouldBe None
    Failures.Known.unapply(new SQLException("connection lost", "08006")).value.failure shouldBe
      FailureClass.Transient
  }

  test("a chain of causes that loops, or that is very deep, is read to its bound") {
    val first = new IOException("first")
    val second = new IOException("second", first)
    first.initCause(second)
    Failures.classify(first) shouldBe None

    // Deeper than the bound, the failure of SQL is not seen.
    val deep = (1 to 20).foldLeft[Throwable](new SQLException("lost", "08006")) { (cause, n) =>
      new RuntimeException(s"level $n", cause)
    }
    Failures.classify(deep) shouldBe None
    val shallow = (1 to 5).foldLeft[Throwable](new SQLException("lost", "08006")) { (cause, n) =>
      new RuntimeException(s"level $n", cause)
    }
    classOf(shallow) shouldBe FailureClass.Transient
  }
}
