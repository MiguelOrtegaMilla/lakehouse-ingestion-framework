package lakehouse.ingestion.engine.delta

import java.nio.file.FileAlreadyExistsException
import java.util.concurrent.ConcurrentHashMap

import scala.annotation.tailrec
import scala.util.control.NonFatal

import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.engine.Engine
import io.delta.kernel.exceptions.ConcurrentTransactionException
import io.delta.kernel.utils.CloseableIterable
import io.delta.kernel.{Operation, Table}
import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.TableLocation
import lakehouse.ingestion.core.control.TxnAppId
import lakehouse.ingestion.logstore.{CommitContext, EpochNotInForceException, WriteRefusedException}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

/**
 * The state of a sequence in a domain of the metadata of its table of Delta, said by a commit of
 * Delta Kernel (ADR-0037 §5). It is the one place of the engine that names Kernel.
 *
 * '''What is used of Kernel is public''', and no more than this: `Table.forPath`,
 * `createTransactionBuilder`, `withDomainMetadataSupported`, `withTransactionId`,
 * `withMaxRetries` and `build`; `Transaction.getReadTableVersion`, `addDomainMetadata` and
 * `commit`; `Table.getLatestSnapshot` and `getSnapshotAsOfVersion`, `Snapshot.getDomainMetadata`;
 * and `DefaultEngine.create`. Its interfaces are marked as evolving: what is assumed of them is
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
 * '''What a table is asked that is not Kernel's.''' Its transactions, as every component of the
 * engine reads them (`DeltaTableTransactions`). Whether it keeps the state of its sequences, by
 * the public description of a table of delta-spark, and only for a sequence that has neither a
 * state nor a transaction there. And the names of its domains, for `sequencesIn` alone, by a
 * member of delta-spark that is not public (`DeltaTableTransactions.domainsOf`).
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

  // The transaction first, and then the state: a state that is read later than the transaction
  // is never behind it, and a batch that is committed between the two reads as not committed
  // yet, which it was when the transaction was read.
  override def read(table: TableLocation, sequence: TxnAppId): Read =
    if (tables.shapeOf(table).isEmpty) Read.NoTable
    else {
      val transaction = tables.lastVersion(table, sequence)
      val found = foundAt(table, sequence, version = None)
      reading(found.nonEmpty || transaction.nonEmpty || keepsStates(table), found, transaction)
    }

  override def say(
      table: TableLocation,
      sequence: TxnAppId,
      state: SequenceState,
      inPlaceOf: Option[SequenceState],
      by: CommitContext
  ): Answer = said(table, sequence, state, inPlaceOf, by, alone = false)

  override def commitAlone(
      table: TableLocation,
      sequence: TxnAppId,
      state: SequenceState,
      inPlaceOf: Option[SequenceState],
      by: CommitContext
  ): Answer = said(table, sequence, state, inPlaceOf, by, alone = true)

  override def sequencesIn(table: TableLocation): Vector[TxnAppId] =
    tables
      .domainsOf(table)
      .fold(Vector.empty[TxnAppId])(_.toVector.flatMap(sequenceOf).sortBy(_.value))

  private def said(
      table: TableLocation,
      sequence: TxnAppId,
      state: SequenceState,
      inPlaceOf: Option[SequenceState],
      by: CommitContext,
      alone: Boolean
  ): Answer = {
    // A commit that says a domain to a table without the feature gives it the feature, and so
    // changes what the table is under every other writer (ADR-0037 §5). A sequence that has a
    // state there has a table with the feature.
    if (inPlaceOf.isEmpty && !keepsStates(table))
      throw new IllegalStateException(
        s"the table at ${table.uri} does not keep the state of the sequences that write it, " +
          s"and the state of $sequence is not said to it"
      )
    val kernel = engineOf(table)
    val name = nameOf(sequence)
    val document = SequenceState.render(state)

    @tailrec def attempt(lost: Int): Answer = {
      val there = Table.forPath(kernel, table.uri)
      val builder = there
        .createTransactionBuilder(kernel, EngineInfo, Operation.MANUAL_UPDATE)
        .withDomainMetadataSupported()
        .withMaxRetries(0)
      val outcome: Either[Answer, Throwable] =
        try {
          val transaction =
            (if (alone) builder.withTransactionId(kernel, sequence.value, state.batch.value)
             else builder).build(kernel)
          // What the table has for the sequence at the very version that the commit is asked
          // to come after: with no retries of Kernel's, nothing is committed between the two.
          val found = foundAt(table, sequence, Some(transaction.getReadTableVersion))
          if (found != inPlaceOf.map(Right(_))) Left(Answer.Anothers(found))
          else {
            transaction.addDomainMetadata(name, document)
            beforeItsCommit()
            val committed = by.attribute(
              transaction.commit(kernel, CloseableIterable.emptyIterable())
            )
            Left(Answer.Said(committed.getVersion, lost))
          }
        } catch {
          // The table has the number of the batch, or a later one: Kernel does not take it twice.
          case _: ConcurrentTransactionException if alone => Left(Answer.AlreadyCommitted)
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
                    s"$sequence was to be said at: it is asked for again, from the table as it is"
                )
                attempt(lost + 1)
              }
            case None =>
              throw causes
                .collectFirst { case refused: WriteRefusedException => refused }
                .getOrElse(failed)
          }
      }
    }
    attempt(lost = 0)
  }

  /** What a table has for a sequence, now or at a version of it. */
  private def foundAt(table: TableLocation, sequence: TxnAppId, version: Option[Long]): Found = {
    val kernel = engineOf(table)
    val there = Table.forPath(kernel, table.uri)
    val snapshot =
      version.fold(there.getLatestSnapshot(kernel))(there.getSnapshotAsOfVersion(kernel, _))
    val said = snapshot.getDomainMetadata(nameOf(sequence))
    Option.when(said.isPresent)(SequenceState.parse(said.get))
  }

  /** Whether a table has the feature of Delta by which it keeps a domain of its metadata. */
  private def keepsStates(table: TableLocation): Boolean =
    DeltaTable
      .forPath(spark, table.uri)
      .detail()
      .select("tableFeatures")
      .head()
      .getSeq[String](0)
      .contains(Feature)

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
  val Feature = "domainMetadata"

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
}
