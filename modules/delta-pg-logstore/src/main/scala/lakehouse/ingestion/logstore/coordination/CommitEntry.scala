package lakehouse.ingestion.logstore.coordination

import java.util.UUID

/**
 * A writer's bid for one commit version of a table.
 *
 * @param tempPath where the commit's bytes are, relative to `_delta_log`. It contains a UUID of
 *   this attempt, so it also identifies the claim: an entry with this path belongs to this
 *   writer, whichever call created it.
 * @param writerInstance `host:pid:spark.app.id`, for the audit trail
 * @param runId the engine run that commits, when the writer knows it (ADR-0004 §3.7)
 * @param generation the generation of the table's registration that the writer read before it
 *   prepared the commit. The version is given only while the registration is still that one.
 * @param epoch the epoch that the writer commits under, if it said one (ADR-0019). The version
 *   is given only while that epoch is the one in force under its key, as the run of the claim
 *   announced it (ADR-0036 §4). A claim that names none is held to none.
 * @param alsoHeldTo the epochs of other keys that the writer holds its commit to as well, if
 *   it said any (ADR-0033 §3): the version is given only while each of them is the one in
 *   force under its key too, as the run of the claim announced it. The entry says the epoch of the claim, and none of these.
 * @param base the version of the table that what the writer commits was shaped against, or -1
 *   where there was no table, if it said one (ADR-0026). The version is given only where no
 *   commit after the base may have changed the metadata or the protocol of the table. A claim
 *   that names none is held to none.
 * @param changesMetadata whether the commit may change the metadata or the protocol of the
 *   table, as its lines say (`CommitLines`): what a claim with a base after it is held to. A
 *   claim that does not say is taken to (fail closed).
 */
final case class Claim(
    table: TableUri,
    version: Long,
    tempPath: String,
    writerInstance: String,
    runId: Option[UUID],
    generation: Long,
    epoch: Option[WriterEpoch] = None,
    base: Option[Long] = None,
    changesMetadata: Boolean = true,
    alsoHeldTo: Seq[WriterEpoch] = Nil
) {
  require(version >= 0, s"a commit version cannot be negative: $version")
  require(
    alsoHeldTo.isEmpty || epoch.nonEmpty,
    "a claim that is held to the epochs of other keys names its own"
  )
  require(
    epoch.isEmpty || runId.nonEmpty,
    "a claim that names an epoch names its run: an epoch is of the run that announced it"
  )
  require(
    (epoch.toSeq ++ alsoHeldTo).map(_.key).distinct.size == epoch.size + alsoHeldTo.size,
    s"a claim is held to one epoch of a key: ${(epoch.toSeq ++ alsoHeldTo).mkString(", ")}"
  )
  require(tempPath.nonEmpty, "a claim needs the path of its temporary file")
  require(writerInstance.nonEmpty, "a claim needs the instance that makes it")
  base.foreach { named =>
    require(
      named >= -1 && named < version,
      s"the base of a commit is a version before it, or -1: $named, for version $version"
    )
  }
}

/**
 * A commit version that belongs to a writer (ADR-0004 §3.1).
 *
 * From the moment the entry exists, the commit is durable: whoever finds the entry incomplete
 * publishes `tempPath` as the commit file.
 *
 * @param complete the commit file is published and that was acknowledged
 * @param changesMetadata whether the commit may change the metadata or the protocol of the
 *   table (ADR-0026); none, for an entry made before the registry recorded it, which is taken
 *   as one that may
 * @param basedOn the base that the commit named; none, if it named none
 */
final case class CommitEntry(
    table: TableUri,
    version: Long,
    tempPath: String,
    complete: Boolean,
    writerInstance: String,
    runId: Option[UUID],
    changesMetadata: Option[Boolean],
    basedOn: Option[Long]
)
