package lakehouse.ingestion.engine

import java.io.IOException
import java.sql.SQLException

import scala.util.control.NonFatal

import io.delta.exceptions.{
  ConcurrentAppendException,
  ConcurrentDeleteDeleteException,
  ConcurrentDeleteReadException,
  ConcurrentTransactionException,
  ConcurrentWriteException,
  MetadataChangedException,
  ProtocolChangedException
}
import lakehouse.ingestion.engine.connector.KeptRows
import lakehouse.ingestion.engine.control.DatabaseFailure
import lakehouse.ingestion.engine.delta.SequenceStates
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.logstore.{
  CommitMissingException,
  CommitPublicationPendingException,
  CountNotExpectedException,
  EpochNotInForceException,
  NotSaidException,
  RegistrationChangedException,
  StaleRegistrationException,
  TableChangedSinceBaseException,
  TableNotRegisteredException,
  TableTaintedException,
  UncoordinatedWriteException,
  UnpublishableCommitException
}
import lakehouse.ingestion.logstore.coordination.{CoordinationSchemaException, TableUri}

/**
 * What a failure that reached the end of a run is, if anything knows (ADR-0022 §2): the one
 * place where what was raised without a class, from inside a library, is given one.
 *
 * What knows the class of a failure where it raises it says so there (`RunFailedException`).
 * What comes from a database, from the LogStore or from Delta is raised by code that does not
 * know what it means for a run, and arrives wrapped: in a failure of I/O, in a job of Spark, in
 * whatever called it. So the chain of causes is read, to a bounded depth, in this order:
 *
 *  1. a failure that has its class, whatever it is wrapped in;
 *  2. the LogStore, which says what it refused and why. It refuses a table for what it knows of
 *     the table, or of itself, and running again does not mend that: a table that is tainted,
 *     is not registered, has a registry that its log contradicts or a commit that cannot be
 *     published, or was written without it; a coordination schema of another version. Two of
 *     its failures pass once the transaction starts again from the table as it is now: a
 *     registration that an operator changed under the commit, and a commit that took its
 *     version and whose publication is pending, which the next look at the table publishes.
 *     And a commit that it refused for the version that its rows were shaped against, which
 *     another writer changed the table after, is a conflict (ADR-0026);
 *  3. the conflicts of Delta, as ADR-0010 §1 has them;
 *  4. an error of a database, by its SQLState (`DatabaseFailure`). The LogStore gives every
 *     failure of its own database as a failure of I/O around it, so one that a failure of I/O
 *     wraps is the coordination database's, and one that nothing wraps is the control plane's;
 *  5. the storage of a table that failed while what the table has saved of a sequence was
 *     read, or a state said to it (`SequenceStates.StorageFailedException`): it passes, and the
 *     table is read again. It is looked at after the LogStore and its database, which what
 *     reads and says a saved state goes through, and which say what they are by themselves;
 *  6. a copy of rows that Spark kept apart from what they were read of (`KeptRows`) and that a
 *     read found no longer there. One that the run did not let go was lost with the executor
 *     that had it, and passes: the batch is planned, and the attempt after reads its rows again
 *     of what they were read of. One that the run let go before it read it is a mistake of the
 *     application, which says so with its class (`ofACopy`).
 *
 * What none of these is has no class: a mistake of the application, or a failure that nothing
 * has shown the class of yet. It is not guessed: a class is added with the test that shows it.
 *
 * '''The connector of a source is not asked here.''' It says what a failure of its source is
 * where its source is read (`SourceConnector.failure`), and the JDBC connector takes a failure
 * of SQL that nothing of I/O wraps for its database's: here, that would be the control plane's.
 */
object Failures {

  /** What mends a schema of the coordination store that is behind the one of this process. */
  val MigrateIt = "The schema is brought to its version by the command migrate"

  /**
   * @return the failure with its class and a message for a person, which says nothing that the
   *   failure did not say of itself (no secret, no value of a row); none, if nothing knows what
   *   it is
   */
  def classify(error: Throwable): Option[RunFailedException] = {
    val causes = chain(error)
    causes
      .collectFirst { case classed: RunFailedException => classed }
      .orElse(causes.iterator.map(ofTheLogStore(_, error)).collectFirst { case Some(c) => c })
      .orElse(causes.iterator.map(ofDelta(_, error)).collectFirst { case Some(c) => c })
      .orElse(ofADatabase(causes, error))
      .orElse(ofASavedState(causes, error))
      .orElse(ofACopy(error))
  }

  /**
   * The storage of a table failed under a read of what the table has saved of a sequence, or
   * under the commit that says a state to it. Of the failure itself only its type is said: its
   * message was written for nobody in particular.
   */
  private def ofASavedState(
      causes: Seq[Throwable],
      error: Throwable
  ): Option[RunFailedException] =
    causes.collectFirst { case failed: SequenceStates.StorageFailedException =>
      val storage = causes
        .drop(causes.indexOf(failed) + 1)
        .collectFirst { case io: IOException => io.getClass.getName }
        .getOrElse(failed.getClass.getName)
      RunFailedException.transient(
        if (failed.saying)
          s"the state of ${failed.sequence} could not be said to the table at " +
            s"${failed.table.uri}, whose storage failed ($storage): the table may have the " +
            "state, or not, and is read again when this is tried again. The log of the " +
            "instance has the failure whole"
        else
          s"what the table at ${failed.table.uri} has saved of the state of " +
            s"${failed.sequence} could not be read: the storage of the table failed " +
            s"($storage). Nothing was written for it, and the table is read again when this " +
            "is tried again. The log of the instance has the failure whole",
        error
      )
    }

  /**
   * What a failure of an attempt at a batch is said as before the run lets go of what its read
   * kept (`ReadResult.Kept.letGo`), which notes each copy as let go: as it is, but for a read of a
   * copy that is no longer there that nothing gave a class, which is given its class now
   * (`ofACopy`), while whether the run let the copy go is still what it was when the read failed.
   */
  def beforeLettingGo(error: Throwable): Throwable =
    if (chain(error).exists(_.isInstanceOf[RunFailedException])) error
    else ofACopy(error).getOrElse(error)

  /**
   * What a read of a copy of rows that Spark kept apart from what they were read of fails with,
   * where the copy is no longer there (`KeptRows.gone`): transient, for a copy lost with the
   * executor that had it; and a mistake of the application, for one that the run let go before
   * it read it. None, for any other failure.
   *
   * It is asked before what the run kept is let go after the failure, where it is: a copy let go
   * after a read of it failed is not one that was read after it was let go.
   */
  private def ofACopy(error: Throwable): Option[RunFailedException] =
    KeptRows.gone(error).map { copy =>
      if (KeptRows.readAfterItWasLetGo(error))
        RunFailedException.internal(
          s"the run read a copy of rows that it had let go: Spark found no block ${copy.block} " +
            "of it, a copy that the run kept apart from what its rows were read of and let go " +
            "before this read. A mistake of the application: the batch stays planned, and a " +
            "run of this release may meet it again",
          error
        )
      else
        RunFailedException.transient(
          s"a copy of rows that the run kept on the disks of its executors, apart from what " +
            s"they were read of, is no longer there, as when an executor that had it is gone: " +
            s"Spark found no block ${copy.block} of it. The batch stays planned, and its rows " +
            "are read again of what they were read of when it is run again",
          error
        )
    }

  /**
   * What is said of a failure that nothing classified, where a person reads it: the audit trail
   * of its run, and the error of its process (ADR-0022 §3). Its type and where it was thrown,
   * and not what it says: its message was written for nobody in particular, and may hold what
   * it was handed, a value of a row among it. The failure is in the log of the instance, whole.
   */
  def unclassified(error: Throwable): String = {
    val where = error.getStackTrace.headOption.fold("no frame") { frame =>
      val file = Option(frame.getFileName).fold("")(name => s"($name:${frame.getLineNumber})")
      s"${frame.getClassName}.${frame.getMethodName}$file"
    }
    s"nothing classified the failure, a mistake of the application: ${error.getClass.getName} " +
      s"at $where. The log of the instance has it whole"
  }

  /**
   * A failure that something knows the class of, as a pattern of a `catch`: one that says its
   * class, or one that the classifier knows. A fatal error of the JVM is never one.
   */
  object Known {
    def unapply(error: Throwable): Option[RunFailedException] =
      if (NonFatal(error)) classify(error) else None
  }

  private def ofTheLogStore(cause: Throwable, error: Throwable): Option[RunFailedException] = {
    // What the LogStore says, with what is added to it after one period: a message of the
    // LogStore may end with its own.
    def refused(more: String = ""): Option[RunFailedException] =
      Some(
        RunFailedException.permanent(
          s"the LogStore refused a table of the run, and running again does not mend it: " +
            s"${firstLine(cause.getMessage).stripSuffix(".")}$more. Nothing was committed to it",
          error
        )
      )
    cause match {
      case tainted: TableTaintedException => refused(readoptIt(tainted.table))
      // A refusal that an operation of an operator ends names the operation, whole (P12.8).
      case unknown: TableNotRegisteredException => refused(adoptIt(unknown.table))
      case stale: StaleRegistrationException => refused(resetIt(stale.table))
      case missing: CommitMissingException => refused(resetIt(missing.table))
      case lost: UnpublishableCommitException => refused(readoptIt(lost.table))
      case foreign: UncoordinatedWriteException =>
        refused(
          ". The table is tainted by it, and refuses every commit until an operator has looked " +
            s"at its log and adopted it again (ADR-0004 §3.5)${readoptIt(foreign.table)}"
        )
      // A schema newer than the LogStore is mended by a newer application, which the LogStore
      // says, and by no migration.
      case schema: CoordinationSchemaException
          if schema.state == CoordinationSchemaException.State.Newer =>
        refused()
      case _: CoordinationSchemaException =>
        refused(s". $MigrateIt")
      // A write that names the version its rows were shaped against shapes them again when the
      // LogStore refuses it for that (`BatchWrite`, ADR-0026). One that comes here may pass once
      // the table is left alone, as the run tries it again.
      case _: TableChangedSinceBaseException =>
        Some(
          RunFailedException.conflict(
            "another writer changed the schema or the protocol of a table after a write of the " +
              s"run was shaped against it: ${firstLine(cause.getMessage)}",
            error
          )
        )
      // Two counts of a batch that are to agree do not (ADR-0032): a mistake of the application,
      // which running again does not mend, and which nothing of the batch reached its table by.
      case _: CountNotExpectedException =>
        Some(
          RunFailedException.internal(
            s"a commit of the run does not say what the run counted of its batch: " +
              s"${firstLine(cause.getMessage).stripSuffix(".")}. Nothing of it was committed, " +
              "and the batch stays planned: the next run reads it again, and meets the same " +
              "difference until the application is mended or the batch is given up " +
              "(abandon-batch) (ADR-0032)",
            error
          )
        )
      // The commit of a batch does not say the state of its sequence that the run gave it
      // (ADR-0037 §1): a mistake of the application, as a count that does not agree is, and one
      // that nothing of the batch reached its table by.
      case _: NotSaidException =>
        Some(
          RunFailedException.internal(
            "a commit of the run does not say the state of its sequence as the run gave it: " +
              s"${firstLine(cause.getMessage).stripSuffix(".")}. Nothing of it was committed, " +
              "and the batch stays planned: the next run reads it again, and meets the same " +
              "until the application is mended or the batch is given up (abandon-batch) " +
              "(ADR-0037)",
            error
          )
        )
      case _: RegistrationChangedException | _: CommitPublicationPendingException =>
        Some(
          RunFailedException.transient(
            "a commit of the run is to be looked at again, from the table as it is now: " +
              firstLine(cause.getMessage),
            error
          )
        )
      case _ => None
    }
  }

  private def ofDelta(cause: Throwable, error: Throwable): Option[RunFailedException] =
    cause match {
      case _: ConcurrentAppendException | _: ConcurrentDeleteReadException |
          _: ConcurrentDeleteDeleteException | _: ConcurrentWriteException =>
        Some(
          RunFailedException.conflict(
            s"another writer changed what a write of the run read: ${firstLine(cause.getMessage)}",
            error
          )
        )
      // The write of a batch shapes its rows again against the table as it is now, and refuses
      // for good one that the policy of its source does not take (`BatchWrite`, ADR-0025 §10).
      // One that comes here may pass once the table is left alone, as the run tries it again.
      case _: MetadataChangedException | _: ProtocolChangedException =>
        Some(
          RunFailedException.conflict(
            "another writer changed the schema or the protocol of a table under a write of " +
              s"the run: ${firstLine(cause.getMessage)}",
            error
          )
        )
      // Two writers of one sequence: what the lease of a source is there to prevent. The write
      // of a batch asks its table whether the other wrote the batch (`BatchWrite`).
      case _: ConcurrentTransactionException =>
        Some(
          RunFailedException.permanent(
            "another writer committed to a table under the name of the sequence of the run, " +
              s"while the run wrote to it: ${firstLine(cause.getMessage)}",
            error
          )
        )
      case _ => None
    }

  private def ofADatabase(causes: Seq[Throwable], error: Throwable): Option[RunFailedException] = {
    val sql = causes.indexWhere(_.isInstanceOf[SQLException])
    Option.when(sql >= 0) {
      val what =
        if (causes.take(sql).exists(_.isInstanceOf[IOException]))
          "the LogStore could not have a commit of the run coordinated by its database"
        else "the run could not go on with its control plane"
      DatabaseFailure.of(what, error, DatabaseFailure.said(error)) match {
        case DatabaseFailure.Unreachable(message) => RunFailedException.transient(message, error)
        case DatabaseFailure.Refused(message) => RunFailedException.permanent(message, error)
      }
    }
  }

  /**
   * The refusal of a commit that a run made under an epoch that is no longer the one in force
   * for its lease (ADR-0019), in whatever Spark and Delta wrapped it. It says that the lease of
   * the run is another's, and it has no class: the run stops, and is not tried again.
   */
  def outOfTurn(error: Throwable): Option[EpochNotInForceException] =
    chain(error).collectFirst { case refused: EpochNotInForceException => refused }

  /** The failure and its causes, outermost first, each once and no more than `MaxCauses`. */
  private def chain(error: Throwable): Vector[Throwable] =
    Iterator
      .iterate(Option(error))(_.flatMap(e => Option(e.getCause).filter(_ ne e)))
      .takeWhile(_.nonEmpty)
      .flatten
      .take(MaxCauses)
      .toVector
      .distinct

  /** As deep as `DatabaseFailure` reads a failure of a database. */
  private val MaxCauses = 16

  /** How an operator adopts a tainted table again, once its log is right: the command whole. */
  private def readoptIt(table: TableUri): String =
    s". Once its log has been looked at and is right, it is adopted again with: " +
      s"lakehouse-ingestion maintain-table readopt --table ${table.value} --profile <file> " +
      "--password <reference> --reason <text>"

  /** How an operator gives the LogStore a table that it does not know: the command whole. */
  private def adoptIt(table: TableUri): String =
    ". Once what is at that path has been looked at, and its writers are stopped, a table " +
      "that the engine made is given to the LogStore with: lakehouse-ingestion maintain-table " +
      s"adopt --table ${table.value} --profile <file> --password <reference> --reason <text>"

  /**
   * How an operator ends the refusal of a table whose registry knows more than its log has:
   * the command whole, for the table that is gone, and the other operation for one that is
   * there, which `reset` refuses.
   */
  private def resetIt(table: TableUri): String =
    ". If the table is gone, and is to be made again, its registry is reset with: " +
      s"lakehouse-ingestion maintain-table reset --table ${table.value} --profile <file> " +
      "--password <reference> --reason <text>. If it is there, with a log that was cut " +
      "short, it is adopted again as it stands, once its log has been looked at, with " +
      "readopt in place of reset"

  private def firstLine(message: String): String =
    Option(message).flatMap(_.linesIterator.map(_.trim).find(_.nonEmpty)).getOrElse("no message")
}
