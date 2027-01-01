package lakehouse.ingestion.engine.control

import java.sql.{Connection, ResultSet, SQLException}
import java.time.{Instant, OffsetDateTime, ZoneOffset}
import java.util.UUID

import scala.util.Using

import io.circe.Json
import lakehouse.ingestion.core.config.{RelativePath, SourceId, TableLocation}
import lakehouse.ingestion.core.control._

/**
 * The batches of the write-ahead log (ADR-0005 §3): the plan of each batch, written down before
 * anything is read, and what became of it.
 *
 * A plan is what makes a run that died recoverable. Whatever a run was in the middle of, the
 * plan is there, and says exactly what the batch was to read: the next run reads the same, and
 * Delta, which knows the batch by its number, takes it once.
 *
 * Every method runs on the connection it is given. Those that write are to be called in a
 * transaction that has the lease of the source locked and checked (`Leases.holds`), which
 * `LeasedRun` sees to.
 */
object Batches {

  // The floor of the numbers of a sequence, as a scalar of SQL with the sequence as its one
  // parameter: the greatest number that a recovery found a table to have for it.
  private val Floor =
    "(SELECT NULLIF(max(batch_floor), 0) FROM control.state_recovery WHERE txn_app_id = ?)"

  /**
   * The batches of the sequences of `source` that are planned and not committed, of whatever
   * layer and of whatever backfill, in the order of their sequences: what an erasure asks
   * before it deletes anything (ADR-0035), since a batch that is planned may have read the
   * rows that it is to delete, and is finished by a run that comes after it.
   */
  @throws[SQLException]
  def plannedOf(connection: Connection, source: SourceId): Vector[BatchId] =
    Using.resource(
      connection.prepareStatement(
        """SELECT txn_app_id, batch_seq FROM control.ingestion_batch
          | WHERE source_id = ? AND status = 'PLANNED'
          | ORDER BY txn_app_id, batch_seq""".stripMargin
      )
    ) { statement =>
      statement.setString(1, source.value)
      Using.resource(statement.executeQuery()) { rows =>
        def known[A](column: String, parsed: Either[String, A]): A =
          parsed.fold(
            reason =>
              throw new IllegalStateException(
                s"control.ingestion_batch.$column '${rows.getString(column)}' $reason"
              ),
            identity
          )
        Iterator
          .continually(rows)
          .takeWhile(_.next())
          .map { row =>
            BatchId(
              known("txn_app_id", TxnAppId.parse(row.getString("txn_app_id"))),
              known("batch_seq", BatchSeq.of(row.getLong("batch_seq")))
            )
          }
          .toVector
      }
    }

  private val Columns =
    """txn_app_id, batch_seq, source_id, layer, run_kind, plan::text AS plan, status,
      |planned_by_run, planned_at, committed_by_run, committed_at, outputs::text AS outputs,
      |abandoned_by_run, abandoned_at, abandon_reason, abandon_detail::text AS abandon_detail,
      |target_table, reprocess_of, input_bronze_versions::text AS input_bronze_versions,
      |source_clock, planned_at_version, table_changes::text AS table_changes""".stripMargin

  /**
   * The batch of a sequence that is planned and not committed. There is one at most: the next
   * batch is planned once this one is committed.
   */
  @throws[SQLException]
  def planned(connection: Connection, app: TxnAppId): Option[PlannedBatch] =
    Using.resource(
      connection.prepareStatement(
        s"SELECT $Columns FROM control.ingestion_batch WHERE txn_app_id = ? AND status = 'PLANNED'"
      )
    ) { statement =>
      statement.setString(1, app.value)
      Using.resource(statement.executeQuery()) { row =>
        Option.when(row.next())(record(row)).map { batch =>
          PlannedBatch(
            batch.id,
            batch.plan,
            batch.plannedBy,
            batch.plannedAt,
            batch.target,
            batch.reprocessOf,
            batch.plannedAtVersion
          )
        }
      }
    }

  /**
   * The last number of a batch that the sequence has, whatever became of that batch: the one
   * that the next plan comes after. It is the greater of the batches that the control plane
   * has of the sequence and of the floor that a recovery of its state left
   * (`Recoveries.floor`, ADR-0037 §9): the batches that a table has of the sequence and that
   * this control plane never numbered. None, for a sequence with neither.
   */
  @throws[SQLException]
  def last(connection: Connection, app: TxnAppId): Option[BatchSeq] =
    Using.resource(
      connection.prepareStatement(
        s"""SELECT GREATEST(
           |  (SELECT max(batch_seq) FROM control.ingestion_batch WHERE txn_app_id = ?),
           |  $Floor)""".stripMargin
      )
    ) { statement =>
      statement.setString(1, app.value)
      statement.setString(2, app.value)
      Using.resource(statement.executeQuery()) { row =>
        row.next()
        val seq = row.getLong(1)
        if (row.wasNull()) None else Some(known("batch_seq", BatchSeq.of(seq)))
      }
    }

  /**
   * The last batch of the sequence that was committed with an output in `table`: the one whose
   * transaction the table had when the control plane last knew what it wrote there (ADR-0037
   * §7). A batch with no row whose table was not there has no output (§4), and one that was
   * given up wrote nothing to its table. None, for a sequence that wrote nothing there.
   */
  @throws[SQLException]
  def lastWrittenTo(connection: Connection, app: TxnAppId, table: RelativePath): Option[BatchSeq] =
    Using.resource(
      connection.prepareStatement(
        // By the key of the table, from its last batch back: it is the last, or near it.
        """SELECT batch_seq FROM control.ingestion_batch
          | WHERE txn_app_id = ? AND status = 'COMMITTED' AND outputs @> ?::jsonb
          | ORDER BY batch_seq DESC LIMIT 1""".stripMargin
      )
    ) { statement =>
      statement.setString(1, app.value)
      statement.setString(
        2,
        Json.arr(Json.obj("table" -> Json.fromString(table.value))).noSpaces
      )
      Using.resource(statement.executeQuery()) { row =>
        Option.when(row.next())(known("batch_seq", BatchSeq.of(row.getLong(1))))
      }
    }

  /**
   * Writes a plan down, as the next batch of the sequence of `start`: the number after the
   * last one the sequence has, whatever became of that one, and after the floor that a
   * recovery of its state left (`last`). A number belongs to one plan.
   *
   * @param target the table that the batch is to write its data to. It is written down with the
   *   plan, and as little changed afterwards: it is the table that is asked whether it has the
   *   batch, by whichever run finishes it
   * @param reprocessOf the batch whose files it reads again, for a run of the kind `reprocess`,
   *   which names one, and for no other (ADR-0021 §4)
   * @param tableAt the version that `target` had, read just before the plan is written; none,
   *   where there is no table there yet (`PlannedBatch.plannedAtVersion`)
   * @throws java.lang.IllegalArgumentException if the plan could not be read back (`StoredJson`):
   *   it is not written, since a plan that cannot be read is a source that cannot be recovered
   * @throws java.sql.SQLException with state 23505 if the sequence has a planned batch already
   */
  @throws[SQLException]
  def plan(
      connection: Connection,
      start: RunStart,
      plan: Json,
      target: TableLocation,
      reprocessOf: Option[BatchSeq] = None,
      tableAt: Option[Long] = None
  ): PlannedBatch = {
    require(tableAt.forall(_ >= 0), s"a table has no version ${tableAt.getOrElse(0L)}")
    require(
      (start.kind == RunKind.Reprocess) == reprocessOf.nonEmpty,
      s"a batch of the kind ${start.kind.name} reprocesses ${reprocessOf.fold("none")(_.toString)}"
    )
    readable("plan", plan)
    Using.resource(
      connection.prepareStatement(
        s"""INSERT INTO control.ingestion_batch
          |  (txn_app_id, batch_seq, source_id, layer, run_kind, plan, planned_by_run, target_table,
          |   reprocess_of, planned_at_version)
          |SELECT ?, GREATEST(COALESCE(max(batch_seq), 0), COALESCE($Floor, 0)) + 1,
          |       ?, ?, ?, ?::jsonb, ?, ?, ?, ?
          |  FROM control.ingestion_batch WHERE txn_app_id = ?
          |RETURNING batch_seq, planned_at""".stripMargin
      )
    ) { statement =>
      statement.setString(1, start.txnAppId.value)
      statement.setString(2, start.txnAppId.value)
      statement.setString(3, start.source.value)
      statement.setString(4, start.layer.name)
      statement.setString(5, start.kind.name)
      statement.setString(6, plan.noSpaces)
      statement.setObject(7, start.id.uuid)
      statement.setString(8, target.uri)
      reprocessOf match {
        case Some(seq) => statement.setLong(9, seq.value)
        case None => statement.setNull(9, java.sql.Types.BIGINT)
      }
      tableAt match {
        case Some(version) => statement.setLong(10, version)
        case None => statement.setNull(10, java.sql.Types.BIGINT)
      }
      statement.setString(11, start.txnAppId.value)
      Using.resource(statement.executeQuery()) { row =>
        if (!row.next())
          throw new IllegalStateException(s"no batch was written for ${start.txnAppId}")
        PlannedBatch(
          BatchId(start.txnAppId, known("batch_seq", BatchSeq.of(row.getLong("batch_seq")))),
          plan,
          start.id,
          row.getObject("planned_at", classOf[OffsetDateTime]).toInstant,
          Some(target.uri),
          reprocessOf,
          tableAt
        )
      }
    }
  }

  /**
   * The runs of a source that took a batch that was given up, in any of its sequences, in the
   * order they started: those whose writes to a table that batches write before their end, as a
   * quarantine, a reader leaves out (ADR-0018).
   *
   * A run takes one batch (`Runs.took`), and what it writes is of that batch. So the run of a
   * record says which batch it is of, in which sequence, where the number of the batch alone
   * does not: a chunk of a backfill and a batch of the regular sequence may have one number.
   * One batch may have been taken by several runs: the one that planned it and died, and the one
   * that gave it up.
   */
  @throws[SQLException]
  def abandonedBy(connection: Connection, source: SourceId, layer: Layer): Vector[RunId] =
    Using.resource(
      connection.prepareStatement(
        """SELECT run.run_id
          |  FROM control.ingestion_run run
          |  JOIN control.ingestion_batch batch
          |    ON batch.txn_app_id = run.txn_app_id AND batch.batch_seq = run.batch_seq
          | WHERE run.source_id = ? AND run.layer = ? AND batch.status = 'ABANDONED'
          | ORDER BY run.started_at, run.run_id""".stripMargin
      )
    ) { statement =>
      statement.setString(1, source.value)
      statement.setString(2, layer.name)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator.continually(rows).takeWhile(_.next()).map(runOf).toVector
      }
    }

  /**
   * The runs that took a batch, in the order they started: the one that planned it, and each
   * that recovered it, committed it or gave it up. What a table that batches write before their
   * end has of the batch, as a quarantine, is under the id of one of them. None, for a batch
   * that there is not.
   */
  @throws[SQLException]
  def takenBy(connection: Connection, batch: BatchId): Vector[RunId] =
    Using.resource(
      connection.prepareStatement(
        """SELECT run_id FROM control.ingestion_run
          | WHERE txn_app_id = ? AND batch_seq = ?
          | ORDER BY started_at, run_id""".stripMargin
      )
    ) { statement =>
      statement.setString(1, batch.app.value)
      statement.setLong(2, batch.seq.value)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator.continually(rows).takeWhile(_.next()).map(runOf).toVector
      }
    }

  /**
   * The batch that each of some runs of a source took, and how the batch stands: what says, of
   * a row that says its run and the number of its batch, which sequence the number is of, and
   * whether the batch was committed. A run that took no batch, or that is not of the source,
   * is not in it.
   */
  @throws[SQLException]
  def takenOf(
      connection: Connection,
      source: SourceId,
      layer: Layer,
      runs: Seq[RunId]
  ): Map[RunId, (BatchId, BatchStatus)] =
    if (runs.isEmpty) Map.empty
    else
      Using.resource(
        connection.prepareStatement(
          """SELECT run.run_id, batch.txn_app_id, batch.batch_seq, batch.status
            |  FROM control.ingestion_run run
            |  JOIN control.ingestion_batch batch
            |    ON batch.txn_app_id = run.txn_app_id AND batch.batch_seq = run.batch_seq
            | WHERE run.source_id = ? AND run.layer = ? AND run.run_id = ANY (?)""".stripMargin
        )
      ) { statement =>
        statement.setString(1, source.value)
        statement.setString(2, layer.name)
        statement.setArray(
          3,
          connection.createArrayOf("uuid", runs.map(run => run.uuid: AnyRef).toArray)
        )
        Using.resource(statement.executeQuery()) { rows =>
          def known[A](column: String, parsed: Either[String, A]): A =
            parsed.fold(
              reason => throw new IllegalStateException(s"control.ingestion_batch.$column $reason"),
              identity
            )
          Iterator
            .continually(rows)
            .takeWhile(_.next())
            .map { row =>
              val batch = BatchId(
                known("txn_app_id", TxnAppId.parse(row.getString("txn_app_id"))),
                known("batch_seq", BatchSeq.of(row.getLong("batch_seq")))
              )
              runOf(row) -> (batch -> known("status", BatchStatus.parse(row.getString("status"))))
            }
            .toMap
        }
      }

  private def runOf(row: ResultSet): RunId =
    RunId
      .of(row.getObject("run_id", classOf[UUID]))
      .fold(
        reason => throw new IllegalStateException(s"control.ingestion_run.run_id $reason"),
        identity
      )

  /**
   * Marks a planned batch as committed by `run`, with what it wrote.
   *
   * @param sourceClock what the source said the time was before the keys of a reconciliation
   *   were read (ADR-0028 §8); none, for any other batch
   * @param tableChanges the commits that changed the table of the batch for it and not its rows
   *   (`BatchTableChange`), in the order of the log; none recorded where there are none
   * @return false if the batch was not planned: it was committed already, or given up
   */
  @throws[SQLException]
  def commit(
      connection: Connection,
      batch: BatchId,
      run: RunId,
      outputs: Seq[BatchOutput],
      inputs: Option[Json] = None,
      sourceClock: Option[Instant] = None,
      tableChanges: Seq[BatchTableChange] = Nil
  ): Boolean = {
    inputs.foreach(readable("input_bronze_versions", _))
    Using.resource(
      connection.prepareStatement(
        """UPDATE control.ingestion_batch
          |   SET status = 'COMMITTED', committed_by_run = ?, committed_at = now(),
          |       outputs = ?::jsonb, input_bronze_versions = ?::jsonb, source_clock = ?,
          |       table_changes = ?::jsonb
          | WHERE txn_app_id = ? AND batch_seq = ? AND status = 'PLANNED'""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, run.uuid)
      statement.setString(2, written(outputs).noSpaces)
      inputs match {
        case Some(read) => statement.setString(3, read.noSpaces)
        case None => statement.setNull(3, java.sql.Types.VARCHAR)
      }
      sourceClock match {
        case Some(said) => statement.setObject(4, OffsetDateTime.ofInstant(said, ZoneOffset.UTC))
        case None => statement.setNull(4, java.sql.Types.TIMESTAMP_WITH_TIMEZONE)
      }
      if (tableChanges.isEmpty) statement.setNull(5, java.sql.Types.VARCHAR)
      else statement.setString(5, changed(tableChanges).noSpaces)
      statement.setString(6, batch.app.value)
      statement.setLong(7, batch.seq.value)
      statement.executeUpdate() == 1
    }
  }

  /**
   * Marks a planned batch as given up by `run`, with why (ADR-0018). Its plan stays as it was
   * written, and its number is not used again: the next batch of the sequence has the next.
   *
   * @param reason why, for a person: what is kept of it is its first `Runs.MaxMessageLength`
   *   characters
   * @param detail what of the plan could not be run, in a form of the caller's own
   * @return false if the batch was not planned: it was committed already, or given up
   * @throws java.lang.IllegalArgumentException if the reason says nothing, or the detail could
   *   not be read back (`StoredJson`): nothing is written
   */
  @throws[SQLException]
  def abandon(
      connection: Connection,
      batch: BatchId,
      run: RunId,
      reason: String,
      detail: Option[Json]
  ): Boolean = {
    abandonable(reason, detail)
    Using.resource(
      connection.prepareStatement(
        """UPDATE control.ingestion_batch
          |   SET status = 'ABANDONED', abandoned_by_run = ?, abandoned_at = now(),
          |       abandon_reason = ?, abandon_detail = ?::jsonb
          | WHERE txn_app_id = ? AND batch_seq = ? AND status = 'PLANNED'""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, run.uuid)
      statement.setString(2, Runs.stored(reason.trim))
      statement.setString(3, detail.map(_.noSpaces).orNull)
      statement.setString(4, batch.app.value)
      statement.setLong(5, batch.seq.value)
      statement.executeUpdate() == 1
    }
  }

  /** Refuses what an abandoned batch could not say of itself, before anything is written. */
  private[control] def abandonable(reason: String, detail: Option[Json]): Unit = {
    require(reason.trim.nonEmpty, "a batch is not given up without a reason")
    detail.foreach(readable("detail of why a batch is given up", _))
  }

  @throws[SQLException]
  def find(connection: Connection, batch: BatchId): Option[BatchRecord] =
    Using.resource(
      connection.prepareStatement(
        s"SELECT $Columns FROM control.ingestion_batch WHERE txn_app_id = ? AND batch_seq = ?"
      )
    ) { statement =>
      statement.setString(1, batch.app.value)
      statement.setLong(2, batch.seq.value)
      Using.resource(statement.executeQuery())(row => Option.when(row.next())(record(row)))
    }

  /** Refuses a document that could not be read back, before it is written. */
  private[engine] def readable(what: String, document: Json): Unit =
    StoredJson.readable(document).left.foreach { reason =>
      throw new IllegalArgumentException(
        s"the $what cannot be stored, since it could not be read back: $reason"
      )
    }

  // What a batch wrote, as a list of tables and not as a mapping by table: a path is longer than
  // a key that is read back may be, and a list can be asked which batch wrote a version. A
  // version that is not known is written as null, and not left out: the table was written.
  private def written(outputs: Seq[BatchOutput]): Json = Json.fromValues(outputs.map { output =>
    Json.obj(
      "table" -> Json.fromString(output.table.value),
      "version" -> output.version.fold(Json.Null)(Json.fromLong)
    )
  })

  // The commits that changed the table of a batch, as a list in the order of the log.
  private def changed(tableChanges: Seq[BatchTableChange]): Json =
    Json.fromValues(tableChanges.map { change =>
      Json.obj(
        "table" -> Json.fromString(change.table.value),
        "version" -> Json.fromLong(change.version),
        "change" -> Json.fromString(change.change.name)
      )
    })

  private def tableChangesOf(batch: BatchId, text: String): Vector[BatchTableChange] = {
    def wrong(why: String) = throw new IllegalStateException(
      s"the table changes of the batch $batch $why"
    )
    val entries = stored(batch, "table_changes", text).asArray.getOrElse(wrong("are not a list"))
    entries.map { entry =>
      val fields = entry.hcursor
      val change = for {
        table <- fields.get[String]("table").left.map(_ => "have an entry with no table")
        path <- RelativePath.stored(table).left.map(reason => s"name a table that $reason")
        version <- fields.get[Long]("version").left.map(_ => "have an entry with no version")
        _ <- Either.cond(version >= 0, (), "have an entry with a version below 0")
        name <- fields.get[String]("change").left.map(_ => "have an entry that says no change")
        what <- TableChange.parse(name)
      } yield BatchTableChange(path, version, what)
      change.fold(wrong, identity)
    }
  }

  private def outputsOf(batch: BatchId, text: String): Vector[BatchOutput] = {
    def wrong(why: String) = throw new IllegalStateException(
      s"the outputs of the batch $batch $why"
    )
    val entries = stored(batch, "outputs", text).asArray.getOrElse(wrong("are not a list"))
    entries.map { entry =>
      val fields = entry.hcursor
      val output = for {
        table <- fields.get[String]("table").left.map(_ => "have an entry with no table")
        path <- RelativePath.stored(table).left.map(reason => s"name a table that $reason")
        // The field is there for every table; what it has is a version, or null for one that
        // was not known when the batch was committed.
        version <- fields
          .downField("version")
          .success
          .toRight("have an entry with no version")
          .flatMap(_.as[Option[Long]].left.map(_ => "have an entry whose version is no number"))
        _ <- Either.cond(version.forall(_ >= 0), (), "have an entry with a version below 0")
      } yield BatchOutput(path, version)
      output.fold(wrong, identity)
    }
  }

  /**
   * A batch that a run took on, and what the batch wrote if it is committed.
   *
   * @param outputs none, for a batch that is not committed
   */
  final case class Taken(run: RunId, batch: BatchId, outputs: Option[Vector[BatchOutput]])

  /**
   * The batches of every sequence of a source in a layer, each with the runs that took it on
   * (`Runs.took`): the run that planned it, and those that recovered it. The rows of a batch say
   * the run that wrote them, which is one of these, and what its batch recorded when it was
   * committed says where they are (ADR-0028 §3).
   */
  @throws[SQLException]
  def takenBy(connection: Connection, source: SourceId, layer: Layer): Vector[Taken] =
    Using.resource(
      connection.prepareStatement(
        """SELECT r.run_id, b.txn_app_id, b.batch_seq, b.outputs::text AS outputs
          |  FROM control.ingestion_batch b
          |  JOIN control.ingestion_run r
          |    ON r.txn_app_id = b.txn_app_id AND r.batch_seq = b.batch_seq
          | WHERE b.source_id = ? AND b.layer = ?
          | ORDER BY b.txn_app_id, b.batch_seq, r.run_id""".stripMargin
      )
    ) { statement =>
      statement.setString(1, source.value)
      statement.setString(2, layer.name)
      Using.resource(statement.executeQuery()) { row =>
        val taken = Vector.newBuilder[Taken]
        while (row.next()) {
          val id = BatchId(
            known("txn_app_id", TxnAppId.parse(row.getString("txn_app_id"))),
            known("batch_seq", BatchSeq.of(row.getLong("batch_seq")))
          )
          taken += Taken(
            RunId
              .of(row.getObject("run_id", classOf[UUID]))
              .fold(
                reason => throw new IllegalStateException(s"control.ingestion_run.run_id $reason"),
                identity
              ),
            id,
            Option(row.getString("outputs")).map(outputsOf(id, _))
          )
        }
        taken.result()
      }
    }

  private def stored(batch: BatchId, what: String, text: String): Json =
    StoredJson
      .parse(text)
      .fold(
        reason =>
          throw new IllegalStateException(
            s"the $what of the batch $batch cannot be read back: $reason"
          ),
        identity
      )

  private def record(row: ResultSet): BatchRecord = {
    val id = BatchId(
      known("txn_app_id", TxnAppId.parse(row.getString("txn_app_id"))),
      known("batch_seq", BatchSeq.of(row.getLong("batch_seq")))
    )
    def run(column: String): Option[RunId] =
      Option(row.getObject(column, classOf[UUID])).map(uuid => known(column, RunId.of(uuid)))
    def instant(column: String) =
      Option(row.getObject(column, classOf[OffsetDateTime])).map(_.toInstant)

    BatchRecord(
      id = id,
      source = known("source_id", SourceId.parse(row.getString("source_id"))),
      layer = known("layer", Layer.parse(row.getString("layer"))),
      kind = known("run_kind", RunKind.parse(row.getString("run_kind"))),
      plan = stored(id, "plan", row.getString("plan")),
      target = Option(row.getString("target_table")),
      status = known("status", BatchStatus.parse(row.getString("status"))),
      plannedBy = run("planned_by_run").get,
      plannedAt = instant("planned_at").get,
      committedBy = run("committed_by_run"),
      committedAt = instant("committed_at"),
      outputs = Option(row.getString("outputs")).map(outputsOf(id, _)),
      abandoned = instant("abandoned_at").map { at =>
        BatchAbandonment(
          by = run("abandoned_by_run"),
          at = at,
          reason = row.getString("abandon_reason"),
          detail = Option(row.getString("abandon_detail")).map(stored(id, "abandon detail", _))
        )
      },
      reprocessOf = Option(row.getObject("reprocess_of", classOf[java.lang.Long]))
        .map(seq => known("reprocess_of", BatchSeq.of(seq.longValue))),
      inputs = Option(row.getString("input_bronze_versions"))
        .map(stored(id, "input_bronze_versions", _)),
      sourceClock = instant("source_clock"),
      plannedAtVersion =
        Option(row.getObject("planned_at_version", classOf[java.lang.Long])).map(_.longValue),
      tableChanges = Option(row.getString("table_changes")).map(tableChangesOf(id, _))
    )
  }

  private def known[A](column: String, value: Either[String, A]): A =
    value.fold(
      reason => throw new IllegalStateException(s"control.ingestion_batch.$column $reason"),
      identity
    )
}
