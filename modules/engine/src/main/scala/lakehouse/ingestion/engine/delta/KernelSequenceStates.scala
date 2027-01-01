package lakehouse.ingestion.engine.delta

import java.io.IOException
import java.nio.file.FileAlreadyExistsException
import java.util.concurrent.ConcurrentHashMap

import scala.annotation.tailrec
import scala.util.control.NonFatal

import com.fasterxml.jackson.core.JsonProcessingException
import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.engine.Engine
import io.delta.kernel.utils.CloseableIterable
import io.delta.kernel.{Operation, Snapshot, Table}
import lakehouse.ingestion.core.config.TableLocation
import lakehouse.ingestion.core.control.TxnAppId
import lakehouse.ingestion.logstore.{CommitContext, EpochNotInForceException, WriteRefusedException}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

/**
 * The saved state of a sequence in a domain of the metadata of its table of Delta, said by a
 * commit of Delta Kernel (ADR-0037 §2, §6). It is the one place of the engine that names Kernel.
 *
 * '''What is used of Kernel is public''', and no more than this: `Table.forPath`,
 * `createTransactionBuilder`, `withDomainMetadataSupported`, `withMaxRetries` and `build`;
 * `Transaction.getReadTableVersion`, `addDomainMetadata` and `commit`; `Table.getLatestSnapshot`
 * and `getSnapshotAsOfVersion`, `Snapshot.getDomainMetadata`; and `DefaultEngine.create`. Its interfaces are marked as evolving: what is assumed of them is
 * pinned with no code of the engine (`DeltaKernelDomainContractSpec`), and by the contract of
 * this class (`SequenceStatesContract`).
 *
 * '''Its commits go through the LogStore of the session.''' Kernel writes a commit with the
 * store that the Hadoop configuration names for the scheme of the table, under a key of its own
 * (`io.delta.kernel.logStore.<scheme>.impl`). It is given the one that the session names for
 * delta-spark, so that a commit of a state is claimed, held to the epoch of its run and
 * registered as a commit of rows is. A session that names none for the scheme of a table is
 * refused: a state is never committed around the store.
 *
 * '''In place of the one that was read, or not at all.''' A transaction of Kernel says the
 * version that it read. The state of the sequence at that version is compared with the one that
 * whoever asks names, and the commit is asked for with no retries of Kernel's: it is the version
 * after the one that was read, or it is not made. So a state is said only over the very state
 * that was compared, with no commit between the two. A version that another writer took is asked
 * for again from the table as it is then, compared again, up to `attempts` times.
 *
 * '''With no retries of Kernel's''', which would ask two hundred times for a version that the
 * LogStore refuses for good. What a commit failed with is told by its causes: the file of the
 * version was there, and it is asked for again; the epoch of the run is not in force, and the
 * run has lost its turn; any other refusal of the LogStore is thrown as the LogStore threw it,
 * for whatever classifies the failures of a run.
 *
 * '''What Kernel fails with keeps what made it fail''' among its causes
 * (`DeltaKernelFailuresContractSpec`): a refusal of the LogStore, which Kernel lists the log of
 * a table through as well as commits through, and a failure of its database, are thrown as
 * Kernel threw them, and whatever classifies the failures of a run finds them there. A failure
 * of I/O that is neither is of the storage of the table, and is thrown as one
 * (`SequenceStates.StorageFailedException`): a file of the log that could not be read. What the
 * parser of Kernel throws for a file that is cut short is a failure of I/O by its type alone,
 * and is no failure of the storage: the log is not right, and reading it again does not mend it.
 *
 * '''What a table is asked that is not Kernel's.''' Its transactions, and whether it keeps the
 * state of its sequences, as every component of the engine reads what a table is
 * (`DeltaTableTransactions`): both are in the state of the table that a run has by then, and
 * neither is a job. A table that does not keep them has no domain that Kernel reads, and is
 * asked for none.
 *
 * @param spark the session of the run, whose configuration names the LogStore
 * @param tables what reads the transactions of a table
 * @param attempts how many times a state is asked to be said, each from the table as it is,
 *   while other writers take the version that it asks for
 * @param beforeItsCommit what a test does once a state is compared with the table and before
 *   its commit is asked for: nothing, outside tests
 */
final class KernelSequenceStates(
    spark: SparkSession,
    tables: DeltaTableTransactions,
    attempts: Int = KernelSequenceStates.DefaultAttempts,
    beforeItsCommit: () => Unit = () => ()
) extends SequenceStates {
  import KernelSequenceStates._
  import SequenceStates._

  require(attempts >= 1, s"a state is asked to be said once at least, not $attempts times")

  private val engines = new ConcurrentHashMap[String, Engine]

  // The transaction first, and then what is saved: a state that is read later than the
  // transaction is never behind it. A batch that is committed between the two leaves what is
  // saved naming a batch before the last, which says nothing; and an action that sets the state
  // between the two is under the lease of the sequence, as a batch is.
  override def read(table: TableLocation, sequence: TxnAppId): Read =
    tables.shapeOf(table) match {
      case None => Read.NoTable
      case Some(shape) if !shape.keepsStates => reading(keeps = false, None, None)
      case Some(_) =>
        val transaction = tables.lastVersion(table, sequence)
        val found =
          try foundAt(table, sequence, version = None)
          catch {
            case NonFatal(failed) => throw ofItsStorage(table, sequence, saying = false, failed)
          }
        reading(keeps = true, found, transaction)
    }

  override def say(
      table: TableLocation,
      sequence: TxnAppId,
      state: SequenceState,
      inPlaceOf: Option[SequenceState],
      by: CommitContext
  ): Answer = sayAll(table, Seq(Saying(sequence, state, inPlaceOf)), by)

  override def sayAll(table: TableLocation, saying: Seq[Saying], by: CommitContext): Answer = {
    require(saying.nonEmpty, "a commit of states says one at the least")
    require(
      saying.map(_.sequence).distinct.size == saying.size,
      s"a commit says one state for a sequence, and not two: ${saying.map(_.sequence)}"
    )
    val sequences = saying.map(_.sequence).mkString(", ")
    // A commit that says a domain to a table without the feature gives it the feature, and so
    // changes what the table is under every other writer (ADR-0037 §5).
    if (!tables.shapeOf(table).exists(_.keepsStates))
      throw new IllegalStateException(
        s"the table at ${table.uri} does not keep the state of the sequences that write it, " +
          s"and the state of $sequences is not said to it"
      )
    val kernel = engineOf(table)
    val documents = saying.map(one => nameOf(one.sequence) -> SequenceState.render(one.state))

    @tailrec def attempt(lost: Int): Answer = {
      val there = Table.forPath(kernel, table.uri)
      val builder = there
        .createTransactionBuilder(kernel, EngineInfo, Operation.MANUAL_UPDATE)
        .withDomainMetadataSupported()
        .withMaxRetries(0)
      val outcome: Either[Answer, Throwable] =
        try {
          val transaction = builder.build(kernel)
          // What the table has for each sequence at the very version that the commit is asked
          // to come after: with no retries of Kernel's, nothing is committed between the two.
          val read = there.getSnapshotAsOfVersion(kernel, transaction.getReadTableVersion)
          saying.iterator
            .map(one => foundIn(read, one.sequence) -> one)
            .collectFirst {
              case (found, one) if found != one.inPlaceOf.map(Right(_)) => found
            } match {
            case Some(anothers) => Left(Answer.Anothers(anothers))
            case None =>
              documents.foreach { case (name, document) =>
                transaction.addDomainMetadata(name, document)
              }
              beforeItsCommit()
              val committed = by.attribute(
                transaction.commit(kernel, CloseableIterable.emptyIterable())
              )
              Left(Answer.Said(committed.getVersion, lost))
          }
        } catch {
          case NonFatal(failed) => Right(failed)
        }
      outcome match {
        case Left(answer) => answer
        case Right(failed) =>
          val causes = causesOf(failed)
          causes.collectFirst { case refused: EpochNotInForceException => refused } match {
            case Some(refused) => Answer.OutOfTurn(refused)
            case None if causes.exists(_.isInstanceOf[FileAlreadyExistsException]) =>
              if (lost + 1 >= attempts) Answer.VersionLost(lost + 1)
              else {
                log.info(
                  s"another writer took the version of ${table.uri} that the state of " +
                    s"$sequences was to be said at: it is asked for again, from the table as it is"
                )
                attempt(lost + 1)
              }
            case None =>
              throw causes
                .collectFirst { case refused: WriteRefusedException => refused }
                .getOrElse(ofItsStorage(table, saying.head.sequence, saying = true, failed))
          }
      }
    }
    attempt(lost = 0)
  }

  /** What a table has for a sequence, now or at a version of it. */
  private def foundAt(table: TableLocation, sequence: TxnAppId, version: Option[Long]): Found = {
    val kernel = engineOf(table)
    val there = Table.forPath(kernel, table.uri)
    foundIn(
      version.fold(there.getLatestSnapshot(kernel))(there.getSnapshotAsOfVersion(kernel, _)),
      sequence
    )
  }

  /** What a table had for a sequence, as one snapshot of it says. */
  private def foundIn(snapshot: Snapshot, sequence: TxnAppId): Found = {
    val said = snapshot.getDomainMetadata(nameOf(sequence))
    Option.when(said.isPresent)(SequenceState.parse(said.get))
  }

  /** Kernel's engine for the scheme of a table, with the LogStore that the session names. */
  private def engineOf(table: TableLocation): Engine = {
    val scheme = Option(new Path(table.uri).toUri.getScheme).getOrElse {
      throw new IllegalStateException(s"the table at ${table.uri} has no scheme")
    }
    engines.computeIfAbsent(
      scheme,
      _ => {
        val conf: Configuration = spark.sessionState.newHadoopConf()
        val store = Option(conf.get(s"spark.delta.logStore.$scheme.impl")).getOrElse {
          throw new IllegalStateException(
            s"the session names no LogStore for the scheme $scheme (spark.delta.logStore." +
              s"$scheme.impl): the state of a sequence is not committed around the store"
          )
        }
        conf.set(s"io.delta.kernel.logStore.$scheme.impl", store)
        DefaultEngine.create(conf)
      }
    )
  }
}

object KernelSequenceStates {

  private val log = LoggerFactory.getLogger(classOf[KernelSequenceStates])

  /** How many times a state is asked to be said while other writers take its version. */
  val DefaultAttempts = 20

  /** The feature of a table of Delta that keeps the domains of its metadata. */
  val Feature: String = TableShape.KeepsStates

  /**
   * The property that gives a table the feature as it is made: delta-spark takes it from the
   * write that makes the table, and does not keep it among the properties of the table.
   */
  val FeatureProperty = "delta.feature.domainMetadata"

  /**
   * What the table of a sequence is made with, by the write that makes it, which is that of the
   * rows of its first batch: the feature, for the state of the sequences that write the table
   * to be saved in (ADR-0037 §2, §5). Given as the table is made, a domain said to it later is
   * a commit that changes nothing of what the table is. Told to a write of a table that is
   * there, it gives the table nothing, whether it has the feature or not
   * (`DeltaDomainMetadataContractSpec`).
   */
  val OfItsTable: Map[String, String] = Map(FeatureProperty -> "supported")

  /** What a commit of Kernel says made it. */
  private val EngineInfo = "lakehouse-ingestion"

  private def causesOf(failed: Throwable): List[Throwable] =
    Iterator.iterate(failed)(_.getCause).takeWhile(_ != null).take(32).toList

  /**
   * What a read or a commit of Kernel failed with, as it is thrown on: a failure of the storage
   * of the table, where a failure of I/O that is not the parser's is among its causes; as it
   * is, where none is. A refusal of the LogStore and a failure of its database are failures of
   * I/O too, and stay among the causes, where they are found before this is.
   */
  private def ofItsStorage(
      table: TableLocation,
      sequence: TxnAppId,
      saying: Boolean,
      failed: Throwable
  ): Throwable =
    if (
      causesOf(failed).exists(cause =>
        cause.isInstanceOf[IOException] && !cause.isInstanceOf[JsonProcessingException]
      )
    ) new SequenceStates.StorageFailedException(table, sequence, saying, failed)
    else failed
}
