package lakehouse.ingestion.logstore

import java.io.IOException
import java.util.UUID

import lakehouse.ingestion.logstore.coordination.{EpochInForce, WriterEpoch}
import org.apache.hadoop.conf.Configuration

/**
 * Where an application says which of its writers has the turn at some work (ADR-0019).
 *
 * A writer that takes the work over announces its epoch here before it asks a table anything,
 * and then commits inside a context that names the epoch (`CommitContext.forRun`). From the
 * announcement on, a writer under an earlier epoch of the same key commits nothing: what the
 * tables say of its work no longer changes behind whoever asks them.
 *
 * {{{
 * val epoch = WriterEpoch(leaseKey, leaseEpoch)
 * if (!WriterEpochs.announce(spark.sessionState.newHadoopConf(), epoch, runId).isOf(epoch, runId))
 *   stop()
 * val commits = CommitContext.forRun(runId, epoch)
 * commits.attribute { rows.write.format("delta").mode("append").save(table) }
 * }}}
 */
object WriterEpochs {

  /**
   * Announces `epoch` in the coordination store that the LogStores of this JVM with the
   * settings of `conf` commit through.
   *
   * Once it has returned, every commit under an earlier epoch of the key either took its
   * version before, and is in the log for whoever lists it from now on, or is refused.
   *
   * @param conf the Hadoop configuration that Delta hands the LogStore: that of the session
   * @param by the run that announces, which is the one that commits under the epoch: an epoch
   *   is of the run that announced it, and of no other that names the same number
   * @return the epoch in force under the key, and whose it is: that of `epoch` as `by`
   *   announced it, or a later one that was announced before, which says that this writer has
   *   lost its turn already, or the same number as another writer announced it, which says
   *   that it never had it
   * @throws java.io.IOException the settings of the store are not usable, or the store did not
   *   answer: nothing is known to have been announced
   */
  @throws[IOException]
  def announce(conf: Configuration, epoch: WriterEpoch, by: UUID): EpochInForce =
    PostgresLogStore.sharedCoordination(conf).announce(epoch, by)

  /**
   * The epoch in force under each key that has one, and the run that it is of, in the store
   * that the LogStores of this JVM with the settings of `conf` commit through: the writers
   * that it takes a commit of. A read of one moment, by which a later epoch may be in force.
   *
   * @throws java.io.IOException the settings of the store are not usable, or the store did not
   *   answer: nothing is known of who is in turn
   */
  @throws[IOException]
  def inForce(conf: Configuration): Map[String, EpochInForce] =
    PostgresLogStore.sharedCoordination(conf).epochsInForce()
}
