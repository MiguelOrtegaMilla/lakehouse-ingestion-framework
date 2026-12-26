package lakehouse.ingestion.logstore.coordination

import java.io.IOException
import java.util.UUID

/**
 * A `CoordinationStore` in one JVM's memory, for tests of the protocol that need no database,
 * and the `RegistryMaintenance` of the same registry, for tests of an operator's work.
 *
 * Every operation runs under one lock, which is the simplest way to be atomic and linearised.
 * It passes the same `CoordinationStoreContract` and `RegistryMaintenanceContract` as the
 * PostgreSQL implementations: that is what makes a test written against it worth trusting.
 */
final class InMemoryCoordinationStore extends CoordinationStore with RegistryMaintenance {

  private var registrations = Map.empty[TableUri, Registration]
  private var entries = Map.empty[(TableUri, Long), CommitEntry]
  private var epochs = Map.empty[String, EpochInForce]
  private var lastGeneration = 0L
  private var log = Vector.empty[(TableUri, String, MaintenanceRequest)]
  private var collections = Vector.empty[(TableUri, Seq[(String, String)])]

  /** What the maintenance log holds of `table`, oldest first: each operation and its request. */
  def logged(table: TableUri): Seq[(String, MaintenanceRequest)] = synchronized {
    log.collect { case (`table`, operation, request) => (operation, request) }
  }

  /** The files of each collection of the temporary files of `table`, with their fates. */
  def collectedTemps(table: TableUri): Seq[Seq[(String, String)]] = synchronized {
    collections.collect { case (`table`, temps) => temps }
  }

  /** A generation that no registration of this registry has had. Called under the lock. */
  private def nextGeneration(): Long = {
    lastGeneration += 1
    lastGeneration
  }

  override def registration(table: TableUri): Option[Registration] =
    synchronized(registrations.get(table))

  override def register(
      table: TableUri,
      registeredVersion: Long,
      deltaTableId: Option[String]
  ): RegisterResult = {
    require(
      registeredVersion >= Registration.NotYetCreated,
      s"not a registered version: $registeredVersion"
    )
    synchronized {
      registrations.get(table) match {
        case Some(existing) => RegisterResult.AlreadyRegistered(existing)
        case None =>
          val registration =
            Registration(table, registeredVersion, deltaTableId, None, nextGeneration())
          registrations += table -> registration
          RegisterResult.Registered(registration)
      }
    }
  }

  override def entry(table: TableUri, version: Long): Option[CommitEntry] =
    synchronized(entries.get((table, version)))

  override def latestEntry(table: TableUri): Option[CommitEntry] =
    synchronized(entries.values.filter(_.table == table).maxByOption(_.version))

  override def take(claim: Claim): TakeResult = synchronized {
    val key = (claim.table, claim.version)
    val owner = entries.get(key)
    // The first in the order of the keys, of the epochs that the claim is held to.
    val outOfTurn = (claim.epoch.toSeq ++ claim.alsoHeldTo)
      .sortBy(_.key)
      .find(epoch => !epochs.get(epoch.key).exists(held => claim.runId.exists(held.isOf(epoch, _))))
    // A version that is the claim's already is its own whatever was announced since; and a
    // claim out of its turn is told so before anything else.
    if (owner.exists(_.tempPath == claim.tempPath)) TakeResult.Taken
    else if (outOfTurn.exists(epoch => epochs.get(epoch.key).exists(_.epoch == epoch.epoch)))
      TakeResult.EpochOfAnotherWriter(
        outOfTurn.get,
        epochs.get(outOfTurn.get.key).flatMap(_.announcedBy)
      )
    else if (outOfTurn.exists(claim.epoch.contains))
      TakeResult.EpochNotInForce(outOfTurn.flatMap(e => epochs.get(e.key)).map(_.epoch))
    else if (outOfTurn.nonEmpty)
      TakeResult.OtherEpochNotInForce(outOfTurn.get, epochs.get(outOfTurn.get.key).map(_.epoch))
    else
      registrations.get(claim.table) match {
        case None => TakeResult.NotRegistered
        case Some(registration) =>
          owner match {
            case Some(other) => TakeResult.TakenBy(other)
            case None if registration.generation != claim.generation =>
              TakeResult.RegistrationChanged
            case None =>
              changedSinceBase(claim) match {
                case Some(version) => TakeResult.ChangedSinceBase(version)
                case None =>
                  entries += key -> CommitEntry(
                    claim.table,
                    claim.version,
                    claim.tempPath,
                    complete = false,
                    claim.writerInstance,
                    claim.runId,
                    changesMetadata = Some(claim.changesMetadata),
                    basedOn = claim.base
                  )
                  TakeResult.Taken
              }
          }
      }
  }

  /**
   * The first version between the base of a claim and its version whose entry does not say
   * that its commit leaves the metadata and the protocol as they are. Called under the lock.
   */
  private def changedSinceBase(claim: Claim): Option[Long] =
    claim.base.flatMap { base =>
      (base + 1 until claim.version).find { version =>
        !entries.get((claim.table, version)).flatMap(_.changesMetadata).contains(false)
      }
    }

  override def announce(epoch: WriterEpoch, by: UUID): EpochInForce = synchronized {
    java.util.Objects.requireNonNull(by, "an epoch is announced by a run")
    // A later epoch is in force as of whoever announces it; the same one stays whose it is.
    val inForce = epochs
      .get(epoch.key)
      .filter(_.epoch >= epoch.epoch)
      .getOrElse(EpochInForce(epoch.epoch, Some(by)))
    epochs += epoch.key -> inForce
    inForce
  }

  override def epochsInForce(): Map[String, EpochInForce] = synchronized(epochs)

  override def complete(table: TableUri, version: Long, tempPath: String): Boolean =
    synchronized {
      entries.get((table, version)).filter(_.tempPath == tempPath) match {
        case Some(owned) =>
          entries += (table, version) -> owned.copy(complete = true)
          true
        case None => false
      }
    }

  override def taint(table: TableUri, reason: String): Unit = synchronized {
    registrations.get(table) match {
      case Some(registration) if registration.isTainted => ()
      case Some(registration) =>
        registrations += table -> registration.copy(taintReason = Some(reason))
      case None => throw new IOException(s"cannot taint $table: it is not registered")
    }
  }

  override def unfinished(table: TableUri): Seq[CommitEntry] = synchronized {
    entries.values.filter(entry => entry.table == table && !entry.complete).toSeq.sortBy(_.version)
  }

  override def contradicted(table: TableUri, version: Long): Seq[CommitEntry] = synchronized {
    entries.values
      .filter(entry => entry.table == table && (entry.version > version || !entry.complete))
      .toSeq
      .sortBy(_.version)
  }

  override def adopt(
      table: TableUri,
      version: Long,
      deltaTableId: Option[String],
      request: MaintenanceRequest
  ): Boolean = {
    require(version >= 0, s"a table is adopted at a version it has, not at $version")
    synchronized {
      val isNew = !registrations.contains(table)
      if (isNew) {
        registrations += table ->
          Registration(table, version, deltaTableId, taintReason = None, nextGeneration())
        log :+= ((table, "adopt", request))
      }
      isNew
    }
  }

  override def readopt(
      table: TableUri,
      version: Long,
      deltaTableId: Option[String],
      examined: Seq[CommitEntry],
      request: MaintenanceRequest
  ): RegistryChange[Readoption] = {
    require(version >= 0, s"a table is adopted at a version it has, not at $version")
    synchronized {
      registrations.get(table) match {
        case None => RegistryChange.NotRegistered
        case Some(registered) =>
          val now = contradicted(table, version)
          if (now.toSet != examined.toSet) RegistryChange.EntriesChanged(now)
          else {
            entries --= now.map(entry => (entry.table, entry.version))
            registrations += table -> Registration(
              table,
              version,
              deltaTableId.orElse(registered.deltaTableId),
              taintReason = None,
              nextGeneration()
            )
            log :+= ((table, "readopt", request))
            RegistryChange.Applied(Readoption(registered.taintReason, now))
          }
      }
    }
  }

  override def forget(
      table: TableUri,
      examined: Seq[CommitEntry],
      request: MaintenanceRequest
  ): RegistryChange[Unit] =
    synchronized {
      if (!registrations.contains(table)) RegistryChange.NotRegistered
      else {
        val now = unfinished(table)
        if (now.toSet != examined.toSet) RegistryChange.EntriesChanged(now)
        else {
          registrations -= table
          entries = entries.filterNot { case ((owner, _), _) => owner == table }
          log :+= ((table, "reset", request))
          RegistryChange.Applied(())
        }
      }
    }

  override def mayRecord(): Boolean = true

  override def collected(
      table: TableUri,
      request: MaintenanceRequest,
      temps: Seq[(String, String)]
  ): Unit = synchronized {
    log :+= ((table, "collect_temps", request))
    collections :+= ((table, temps))
  }
}
