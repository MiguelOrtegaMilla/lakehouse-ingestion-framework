package lakehouse.ingestion.engine.control

import java.sql.{Connection, PreparedStatement, ResultSet, SQLException, Types}
import java.time.{Instant, OffsetDateTime}
import java.util.UUID

import scala.util.Using

import io.circe.Json
import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.{RelativePath, SourceId}
import lakehouse.ingestion.core.control._

/**
 * The runs of the audit trail (discovery §13.2): one row for each attempt to ingest from a
 * source, written when it starts and once more when it ends.
 *
 * Every method runs on the connection it is given, so that the caller decides what is one
 * transaction: a run is opened with the lease it takes (ADR-0006), and ends well with the
 * commit of the state of its source (ADR-0005 §3, step 7).
 *
 * A run is changed only while it is `RUNNING`, and the methods that change one say whether
 * they did. A run that is told "no" was ended by another: the run that took its lease over
 * found it silent, and marked it abandoned. It is a zombie, and what it did is not committed.
 */
object Runs {

  /**
   * A message is for a person to read, not a place to keep a stack trace: so many characters of
   * it, as Unicode counts them (`Text.upTo`), are kept.
   */
  val MaxMessageLength = 2000

  /**
   * A message as the control plane keeps it: with nothing in it that ends a line or is not
   * written (`Text.printable`), for whatever reads it to a person, and cut to so many characters.
   * A name that a source gives a column may have a line feed in it, and a message names it.
   */
  def stored(message: String): String = Text.upTo(Text.printable(message), MaxMessageLength)

  private val Columns =
    """run_id, source_id, layer, run_kind, txn_app_id, batch_seq, status, instance_id, app_version,
      |config_hash, lease_epoch, started_at, finished_at, rows_read, rows_written, rows_rejected,
      |bytes_read, retries, write_conflicts, commit_contention, error_class, error_message,
      |requested_by, reason, rows_superseded, rows_not_applied, rows_late,
      |rejected_by_type, nothing_planned, compaction_table, compaction_lease_key, compacted,
      |compaction_from_version, skipped_for_run, vacuum_table, vacuum_lease_key, vacuumed,
      |vacuum_from_version, kept_for_run, expire_table, expire_lease_key, erasure_keys,
      |erasure_keeps_rejected_ms""".stripMargin

  private val Insert =
    """INSERT INTO control.ingestion_run
      |  (run_id, source_id, layer, run_kind, txn_app_id, status, instance_id, app_version,
      |   config_hash, lease_epoch, finished_at, requested_by, reason, compaction_table,
      |   compaction_lease_key, skipped_for_run, vacuum_table, vacuum_lease_key, expire_table,
      |   expire_lease_key, erasure_keys, erasure_keeps_rejected_ms)
      |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CASE WHEN ? THEN now() END, ?, ?, ?, ?, ?, ?, ?, ?, ?,
      |        ?, ?)""".stripMargin

  /**
   * Opens a run that took its lease: `RUNNING`, under the epoch it was given.
   *
   * Its configuration is stored first (`ConfigSnapshots.store`): a run points at what it was told.
   */
  @throws[SQLException]
  def open(connection: Connection, start: RunStart, epoch: Epoch): Unit =
    insert(connection, start, RunStatus.Running, Some(epoch), None)

  /**
   * Records a run that found the lease of its source taken: `SKIPPED_LOCKED`. It read nothing
   * and wrote nothing, and is in the audit trail all the same: that a trigger found the source
   * busy is something an operator asks about, and so is which run it found.
   *
   * @param busyFor the run that holds the lease, or the compaction that waits for it
   *   (ADR-0033 §1): a run that exists
   */
  @throws[SQLException]
  def skip(connection: Connection, start: RunStart, busyFor: RunId): Unit =
    insert(connection, start, RunStatus.SkippedLocked, None, Some(busyFor))

  private def insert(
      connection: Connection,
      start: RunStart,
      status: RunStatus,
      epoch: Option[Epoch],
      busyFor: Option[RunId]
  ): Unit =
    Using.resource(connection.prepareStatement(Insert)) { statement =>
      statement.setObject(1, start.id.uuid)
      statement.setString(2, start.source.value)
      statement.setString(3, start.layer.name)
      statement.setString(4, start.kind.name)
      statement.setString(5, start.txnAppId.value)
      statement.setString(6, status.name)
      statement.setString(7, start.instance.value)
      statement.setString(8, start.appVersion)
      statement.setString(9, start.configHash)
      setLong(statement, 10, epoch.map(_.value))
      statement.setBoolean(11, status.ended)
      // Who asked for an operator's action, and why (ADR-0021 §1); a regular run has neither.
      statement.setString(12, start.request.map(_.requestedBy).orNull)
      statement.setString(13, start.request.map(request => Text.printable(request.reason)).orNull)
      // The table that a compaction is to put together, and the lease that it does it under
      // (ADR-0031 §1): said when it starts, whether it gets the lease or is skipped.
      statement.setString(14, start.compacts.map(_.name.value).orNull)
      statement.setString(15, start.compacts.map(_.lease.value).orNull)
      statement.setObject(16, busyFor.map(_.uuid).orNull)
      // And the table that a vacuum is of, with the lease that it runs under (ADR-0034).
      statement.setString(17, start.vacuums.map(_.name.value).orNull)
      statement.setString(18, start.vacuums.map(_.lease.value).orNull)
      // The quarantine that an expiry is of, with its lease, and how much an erasure is of
      // (ADR-0035): how many keys, and never which.
      statement.setString(19, start.expires.map(_.name.value).orNull)
      statement.setString(20, start.expires.map(_.lease.value).orNull)
      setLong(statement, 21, start.erases.map(_.keys))
      setLong(statement, 22, start.erases.map(_.keepsRejectedMillis))
      statement.executeUpdate(): Unit
    }

  /**
   * Ends a run that is running, with what it counted: all in one statement, since what ended
   * does not change.
   *
   * @return false if the run was not `RUNNING`, and nothing was changed: another ended it
   */
  @throws[SQLException]
  def end(connection: Connection, run: RunId, end: RunEnd): Boolean =
    Using.resource(
      connection.prepareStatement(
        """UPDATE control.ingestion_run
          |   SET status = ?, finished_at = now(),
          |       rows_read = ?, rows_written = ?, rows_rejected = ?, bytes_read = ?,
          |       retries = ?, write_conflicts = ?, commit_contention = ?,
          |       error_class = ?, error_message = ?, rows_superseded = ?,
          |       rows_not_applied = ?, rows_late = ?,
          |       rejected_by_type = ?::jsonb, nothing_planned = ?::jsonb, compacted = ?::jsonb,
          |       vacuumed = ?::jsonb, kept_for_run = ?
          | WHERE run_id = ? AND status = 'RUNNING'""".stripMargin
      )
    ) { statement =>
      val (failure, nothingPlanned) = end match {
        case failed: RunEnd.Failed => (Some(RunFailure(failed.failure, failed.message)), None)
        case succeeded: RunEnd.Succeeded => (None, succeeded.nothingPlanned)
      }
      statement.setString(1, end.status.name)
      setLong(statement, 2, end.counts.rowsRead)
      setLong(statement, 3, end.counts.rowsWritten)
      setLong(statement, 4, end.counts.rowsRejected)
      setLong(statement, 5, end.counts.bytesRead)
      setInt(statement, 6, end.counts.retries)
      setInt(statement, 7, end.counts.writeConflicts)
      setInt(statement, 8, end.counts.commitContention)
      statement.setString(9, failure.map(_.failure.name).orNull)
      statement.setString(10, failure.map(f => stored(f.message)).orNull)
      setLong(statement, 11, end.counts.rowsSuperseded)
      setLong(statement, 12, end.counts.rowsNotApplied)
      setLong(statement, 13, end.counts.rowsLate)
      statement.setString(14, end.counts.rejectedByType.map(byType(_).noSpaces).orNull)
      statement.setString(15, nothingPlanned.map(Json.fromJsonObject(_).noSpaces).orNull)
      statement.setString(16, end.compaction.map(compacted(_).noSpaces).orNull)
      statement.setString(17, end.vacuum.map(vacuumed(_).noSpaces).orNull)
      statement.setObject(18, end.keptFor.map(_.uuid).orNull)
      statement.setObject(19, run.uuid)
      statement.executeUpdate() == 1
    }

  /**
   * Records the batch that a running run has taken on: the one it planned, or the one it found
   * planned by a run before it. One batch may be the batch of several runs, of which one
   * commits it.
   *
   * @return false if the run was not `RUNNING`, and nothing was changed
   */
  @throws[SQLException]
  def took(connection: Connection, run: RunId, batch: BatchId): Boolean =
    Using.resource(
      connection.prepareStatement(
        "UPDATE control.ingestion_run SET batch_seq = ? " +
          "WHERE run_id = ? AND txn_app_id = ? AND status = 'RUNNING'"
      )
    ) { statement =>
      statement.setLong(1, batch.seq.value)
      statement.setObject(2, run.uuid)
      statement.setString(3, batch.app.value)
      statement.executeUpdate() == 1
    }

  /**
   * Marks a run that is running as `ABANDONED`: said by the run that takes over its lease, which
   * expired. The run that held it died, or stopped renewing, and ended halfway without a word.
   *
   * @return false if the run was not `RUNNING`: it had ended by itself, and only its lease was left
   */
  @throws[SQLException]
  def abandon(connection: Connection, run: RunId): Boolean =
    Using.resource(
      connection.prepareStatement(
        """UPDATE control.ingestion_run SET status = 'ABANDONED', finished_at = now()
          | WHERE run_id = ? AND status = 'RUNNING'""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, run.uuid)
      statement.executeUpdate() == 1
    }

  /**
   * Records the version that the table of a compaction had when the run first looked at it,
   * once, while the run is running: every commit that the run makes is after it, and it is where
   * the commit of a run that ended with none said is looked for from (`CompactionsFound`). A run
   * that is told a version again, as one that is tried again after an answer that was lost, keeps
   * the one that it had.
   *
   * @return the version that the run looks from: `version`, or the one that it had already; none
   *   if the run is not a compaction that is `RUNNING`, and nothing was changed
   */
  @throws[SQLException]
  def lookedFrom(connection: Connection, run: RunId, version: Long): Option[Long] =
    Using.resource(
      connection.prepareStatement(
        """UPDATE control.ingestion_run
          |   SET compaction_from_version = coalesce(compaction_from_version, ?)
          | WHERE run_id = ? AND run_kind = 'compact' AND status = 'RUNNING'
          |RETURNING compaction_from_version""".stripMargin
      )
    ) { statement =>
      statement.setLong(1, version)
      statement.setObject(2, run.uuid)
      Using.resource(statement.executeQuery()) { rows =>
        Option.when(rows.next())(rows.getLong("compaction_from_version"))
      }
    }

  /**
   * Records the version that the table of a vacuum had when the run looked at it to vacuum it,
   * once, while the run is running, as `lookedFrom` does that of a compaction: both commits of
   * the run are after it, and it is where the commits of a run that ended with no end said are
   * looked for from (`VacuumsFound`).
   *
   * @return the version that the run looks from: `version`, or the one that it had already; none
   *   if the run is not a vacuum that is `RUNNING`, and nothing was changed
   */
  @throws[SQLException]
  def vacuumsFrom(connection: Connection, run: RunId, version: Long): Option[Long] =
    Using.resource(
      connection.prepareStatement(
        """UPDATE control.ingestion_run
          |   SET vacuum_from_version = coalesce(vacuum_from_version, ?)
          | WHERE run_id = ? AND run_kind = 'vacuum' AND status = 'RUNNING'
          |RETURNING vacuum_from_version""".stripMargin
      )
    ) { statement =>
      statement.setLong(1, version)
      statement.setObject(2, run.uuid)
      Using.resource(statement.executeQuery()) { rows =>
        Option.when(rows.next())(rows.getLong("vacuum_from_version"))
      }
    }

  @throws[SQLException]
  def find(connection: Connection, run: RunId): Option[RunRecord] =
    Using.resource(
      connection.prepareStatement(s"SELECT $Columns FROM control.ingestion_run WHERE run_id = ?")
    ) { statement =>
      statement.setObject(1, run.uuid)
      Using.resource(statement.executeQuery())(rows => Option.when(rows.next())(record(rows)))
    }

  /**
   * A row, as the model has it. What the database holds was written through the model and is
   * held to it by its constraints, so a value that the model does not know is a schema and an
   * application that are not each other's: it is said, and not read as something else.
   */
  private def record(row: ResultSet): RunRecord = {
    def known[A](column: String, parse: String => Either[String, A]): A = {
      val text = row.getString(column)
      parse(text).fold(
        reason => throw new IllegalStateException(s"control.ingestion_run.$column '$text' $reason"),
        identity
      )
    }
    def optional[A](column: String, parse: String => Either[String, A]): Option[A] =
      Option(row.getString(column)).map(_ => known(column, parse))
    def long(column: String): Option[Long] = {
      val value = row.getLong(column)
      Option.unless(row.wasNull())(value)
    }
    def instant(column: String) =
      Option(row.getObject(column, classOf[OffsetDateTime])).map(_.toInstant)
    def run(column: String): Option[RunId] =
      Option(row.getObject(column, classOf[UUID])).map { uuid =>
        RunId
          .of(uuid)
          .fold(
            reason => throw new IllegalStateException(s"control.ingestion_run.$column $reason"),
            identity
          )
      }

    RunRecord(
      start = RunStart(
        id = run("run_id").get,
        source = known("source_id", SourceId.parse),
        layer = known("layer", Layer.parse),
        kind = known("run_kind", RunKind.parse),
        instance = known("instance_id", InstanceId.parse),
        appVersion = row.getString("app_version"),
        configHash = row.getString("config_hash"),
        request = Option(row.getString("reason")).map { reason =>
          OperatorRequest.stored(row.getString("requested_by"), reason)
        },
        // The sequence that it acts on is the one it was written with: that of a backfill, or
        // the regular one of its source (ADR-0021 §5).
        backfill = known("txn_app_id", TxnAppId.parse).backfill,
        // Both or neither: the table sees to it.
        compacts = optional("compaction_table", RelativePath.stored).map { table =>
          CompactedTable(table, known("compaction_lease_key", LeaseKey.parse))
        },
        vacuums = optional("vacuum_table", RelativePath.stored).map { table =>
          VacuumedTable(table, known("vacuum_lease_key", LeaseKey.parse))
        },
        expires = optional("expire_table", RelativePath.stored).map { table =>
          ExpiredTable(table, known("expire_lease_key", LeaseKey.parse))
        },
        erases = long("erasure_keys").map { keys =>
          Erasure(keys, long("erasure_keeps_rejected_ms").get)
        }
      ),
      txnAppId = known("txn_app_id", TxnAppId.parse),
      batch = long("batch_seq").map(seq => known("batch_seq", _ => BatchSeq.of(seq))),
      status = known("status", RunStatus.parse),
      epoch = long("lease_epoch").map(epoch => known("lease_epoch", _ => Epoch.of(epoch))),
      startedAt = instant("started_at").get,
      finishedAt = instant("finished_at"),
      counts = RunCounts(
        rowsRead = long("rows_read"),
        rowsWritten = long("rows_written"),
        rowsRejected = long("rows_rejected"),
        bytesRead = long("bytes_read"),
        retries = long("retries").map(_.toInt),
        writeConflicts = long("write_conflicts").map(_.toInt),
        commitContention = long("commit_contention").map(_.toInt),
        rowsSuperseded = long("rows_superseded"),
        rowsNotApplied = long("rows_not_applied"),
        rowsLate = long("rows_late"),
        rejectedByType = optional("rejected_by_type", byTypeOf)
      ),
      failure = optional("error_class", FailureClass.parse).map { failure =>
        RunFailure(failure, Option(row.getString("error_message")).getOrElse(""))
      },
      nothingPlanned = optional(
        "nothing_planned",
        text => StoredJson.parse(text).flatMap(_.asObject.toRight("is no object"))
      ),
      compaction = optional("compacted", compactedOf),
      compactionFrom = long("compaction_from_version"),
      skippedFor = run("skipped_for_run"),
      vacuum = optional("vacuumed", vacuumedOf),
      vacuumFrom = long("vacuum_from_version"),
      keptFor = run("kept_for_run")
    )
  }

  /** What a compaction did, as a document: its commit is there where it made one. */
  private[control] def compacted(compaction: Compaction): Json =
    Json.fromFields(
      Seq(
        "whole" -> Json.fromBoolean(compaction.whole),
        "under_leases" -> Json.fromBoolean(compaction.underLeases)
      ) ++
        // Said of one that waited for the leases of its writers and did not hold them all, and
        // of no other.
        Option.when(compaction.waitedForLeases)("waited_for_leases" -> Json.True) ++
        compaction.commit.map { commit =>
          "commit" -> Json.obj(
            "version" -> Json.fromLong(commit.version),
            "files_removed" -> Json.fromLong(commit.filesRemoved),
            "bytes_removed" -> Json.fromLong(commit.bytesRemoved),
            "files_added" -> Json.fromLong(commit.filesAdded),
            "bytes_added" -> Json.fromLong(commit.bytesAdded)
          )
        }
    )

  private def compactedOf(text: String): Either[String, Compaction] =
    StoredJson.parse(text).flatMap { document =>
      val fields = document.hcursor
      def count(of: io.circe.ACursor, name: String): Either[String, Long] =
        of.get[Long](name)
          .left
          .map(_ => s"says no $name that is a number")
          .filterOrElse(
            _ >= 0,
            s"says a $name below zero"
          )
      def flag(name: String): Either[String, Boolean] =
        fields.get[Boolean](name).left.map(_ => s"does not say whether $name")
      val commit = fields.downField("commit")
      for {
        whole <- flag("whole")
        underLeases <- flag("under_leases")
        // Said only of one that waited for the leases and did not hold them all.
        waited <-
          if (fields.downField("waited_for_leases").failed) Right(false)
          else flag("waited_for_leases")
        made <-
          if (commit.failed) Right(None)
          else
            for {
              version <- count(commit, "version")
              filesRemoved <- count(commit, "files_removed")
              bytesRemoved <- count(commit, "bytes_removed")
              filesAdded <- count(commit, "files_added")
              bytesAdded <- count(commit, "bytes_added")
            } yield Some(
              Compaction.Commit(version, filesRemoved, bytesRemoved, filesAdded, bytesAdded)
            )
        compaction <- Either.cond(
          !waited || (!underLeases && made.isEmpty),
          Compaction(whole, underLeases, made, waited),
          "says that it waited for the leases of its writers and did not hold them all, and " +
            "that it held them, or a commit"
        )
      } yield compaction
    }

  /**
   * What a vacuum did, as a document: by what it went, and each of its two commits where it
   * made it.
   */
  private[control] def vacuumed(vacuum: Vacuum): Json =
    Json.fromFields(
      Seq("retention_ms" -> Json.fromLong(vacuum.retentionMillis)) ++
        vacuum.horizon.map(horizon => "horizon_ms" -> Json.fromLong(horizon.toEpochMilli)) ++
        vacuum.start.map { start =>
          "start" -> Json.obj(
            "version" -> Json.fromLong(start.version),
            "files_to_delete" -> Json.fromLong(start.filesToDelete),
            "bytes_to_delete" -> Json.fromLong(start.bytesToDelete)
          )
        } ++
        vacuum.end.map { end =>
          "end" -> Json.obj(
            "version" -> Json.fromLong(end.version),
            "files_deleted" -> Json.fromLong(end.filesDeleted),
            "directories" -> Json.fromLong(end.directories),
            "completed" -> Json.fromBoolean(end.completed)
          )
        } ++
        vacuum.log.map { log =>
          "log" -> Json.obj(
            "checkpoint" -> Json.fromLong(log.checkpoint),
            "first_commit" -> Json.fromLong(log.firstCommit),
            "temps_removed" -> Json.fromLong(log.tempsRemoved),
            "temps_kept" -> Json.fromLong(log.tempsKept)
          )
        }
    )

  private def vacuumedOf(text: String): Either[String, Vacuum] =
    StoredJson.parse(text).flatMap { document =>
      val fields = document.hcursor
      def count(of: io.circe.ACursor, name: String): Either[String, Long] =
        of.get[Long](name)
          .left
          .map(_ => s"says no $name that is a number")
          .filterOrElse(_ >= 0, s"says a $name below zero")
      def there[A](name: String)(read: io.circe.ACursor => Either[String, A]) = {
        val field = fields.downField(name)
        if (field.failed) Right(None) else read(field).map(Some(_))
      }
      for {
        retention <- count(fields, "retention_ms")
        horizon <-
          if (fields.downField("horizon_ms").failed) Right(None)
          else count(fields, "horizon_ms").map(millis => Some(Instant.ofEpochMilli(millis)))
        start <- there("start") { commit =>
          for {
            version <- count(commit, "version")
            files <- count(commit, "files_to_delete")
            bytes <- count(commit, "bytes_to_delete")
          } yield Vacuum.Start(version, files, bytes)
        }
        end <- there("end") { commit =>
          for {
            version <- count(commit, "version")
            files <- count(commit, "files_deleted")
            directories <- count(commit, "directories")
            completed <- commit
              .get[Boolean]("completed")
              .left
              .map(_ => "does not say whether its end completed")
          } yield Vacuum.End(version, files, directories, completed)
        }
        log <- there("log") { left =>
          for {
            checkpoint <- count(left, "checkpoint")
            first <- count(left, "first_commit")
            removed <- count(left, "temps_removed")
            kept <- count(left, "temps_kept")
            log <- Either.cond(
              first <= checkpoint,
              Vacuum.Log(checkpoint, first, removed, kept),
              "says a first commit of its log after its checkpoint"
            )
          } yield log
        }
        _ <- Either.cond(
          end.forall(ended => start.exists(_.version < ended.version)),
          (),
          "says the commit of an end that is not after that of a start"
        )
        vacuum <- Either.cond(
          log.forall(left => end.exists(_.version <= left.checkpoint)),
          Vacuum(retention, horizon, start, end, log),
          "says what it left of a log before the commit of an end"
        )
      } yield vacuum
    }

  /** The records that a run set apart by type, as a document of one object: by name, each once. */
  private def byType(counts: Map[String, Long]): Json =
    Json.fromFields(counts.toSeq.sortBy(_._1).map { case (name, n) => name -> Json.fromLong(n) })

  private def byTypeOf(text: String): Either[String, Map[String, Long]] =
    StoredJson.parse(text).flatMap { document =>
      document.asObject.toRight("is no object").flatMap { fields =>
        fields.toList.foldLeft[Either[String, Map[String, Long]]](Right(Map.empty)) {
          case (counted, (name, n)) =>
            counted.flatMap { so =>
              n.asNumber
                .flatMap(_.toLong)
                .filter(_ > 0)
                .map(count => so + (name -> count))
                .toRight(s"says of $name what is no count of records")
            }
        }
      }
    }

  private def setLong(statement: PreparedStatement, index: Int, value: Option[Long]): Unit =
    value.fold(statement.setNull(index, Types.BIGINT))(statement.setLong(index, _))

  private def setInt(statement: PreparedStatement, index: Int, value: Option[Int]): Unit =
    value.fold(statement.setNull(index, Types.INTEGER))(statement.setInt(index, _))
}
