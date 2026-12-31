package lakehouse.ingestion.engine.delta

import java.time.Instant

import scala.annotation.tailrec

import io.delta.exceptions.{
  ConcurrentTransactionException,
  MetadataChangedException,
  ProtocolChangedException
}
import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.{EngineColumns, Profile, SourceId, TableLocation}
import lakehouse.ingestion.core.control.{BatchId, RunId, TableChange}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.logstore.{CommitContext, TableChangedSinceBaseException}
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.delta.DeltaTableFeatureException
import org.apache.spark.sql.functions.{col, lit, raise_error}
import org.apache.spark.sql.types.{DataType, StructType}
import org.apache.spark.sql.{
  AnalysisException,
  Column,
  DataFrame,
  DataFrameWriter,
  Row,
  SparkSession
}
import org.slf4j.LoggerFactory

/**
 * Writes the rows of a batch to a table of the lake, once (ADR-0005 §3, steps 5 and 6): what
 * every table that a batch writes is written by, its quarantine and its data alike. The rows
 * are appended, or they take the place of those that the table has of their source (ADR-0028
 * §9), or they are merged into them (ADR-0028 §4).
 *
 * '''A write that Delta makes idempotent.''' The write names its transaction, the sequence
 * of the batch as `txnAppId` and its number as `txnVersion`, and Delta records it in the commit
 * of the rows and skips a write that names one the table has. A batch that is written again,
 * by a run that recovers it or by one that should have stopped, adds nothing. The transactions
 * of a sequence are kept by each table for itself, so the quarantine of a batch and its data
 * are each written once, whichever a run got to.
 *
 * '''Rows in place of those of their source are one commit''', which takes the others away and
 * adds these under the transaction of the batch, by the condition of the write (`replaceWhere`,
 * `_source_id`). It takes no row of another source, and Delta refuses rows of another among
 * those given. With no rows it is a commit all the same: of the rows taken away, or of the
 * transaction alone. It makes the table that is not there, partitioned as the write says. In a
 * table that is not partitioned by `_source_id` it reads the files of every source, and a write
 * of another at once fails it, as a conflict that its run tries again
 * (`DeltaReplaceWhereContractSpec`).
 *
 * '''Rows in place of every row of a table that their source alone writes are one commit''' too,
 * an overwrite of the whole table, which may give the table the schema of its rows. It is
 * refused, for good, where the table has a row of another source: what refuses it is read by
 * its own transaction, when it is run, so that a row of another source committed before the
 * overwrite starts is seen, and one committed after it fails it as a conflict, and is seen when
 * it is written again. A check of the table apart from the write would leave out a row
 * committed between the two, which the overwrite would take away without a word (P10.10). A
 * table that is partitioned another way than the write says is first given that partitioning,
 * in a commit of its own that writes every row of the table again, read whole: Delta does not
 * let an overwrite that changes the partitioning of its table read it by a column that
 * partitioned it before (`DeltaReplaceWhereContractSpec`).
 *
 * '''Rows are merged into those that the table has of their source by one `MERGE`''' (ADR-0028
 * §4, §7): a row given takes the place of the row of its key where it is after it, and one whose
 * key the table does not have is added. Its condition names the source as a literal, so that it
 * looks at the rows of its source alone, and no write to those of another fails it where the
 * table is partitioned by `_source_id`. Every column is given by its name, and Delta is left
 * nothing to decide. With no rows it is a commit all the same, of the transaction alone. It
 * makes no table, and widens no column.
 *
 * '''A `MERGE` has no option of its own.''' Its transaction, and what its commit says of itself,
 * are settings of its session, which every commit of the session after it would take (ADR-0028
 * §5, `DeltaMergeContractSpec`). They are set just before the `MERGE` is run, and taken off when
 * it returns, whatever it came to. A session that has one of them when a `MERGE` is to set them
 * is not that of one run alone, and nothing is merged in it.
 *
 * '''The commit says its batch''' (`CommitMetadata`), '''inside the context of the run'''
 * (`CommitContext`), so that the LogStore records the run in the entry of each commit and
 * counts the versions that the write lost to other writers.
 *
 * '''The commit that holds the transaction of a batch says the state of its sequence after
 * it''' (ADR-0037 §1), where the batch has one to say (`Batch.state`): the rows, the number of
 * the batch and the state are one commit. A commit that the write makes before it, to turn
 * something on for its table, holds no transaction and says no state.
 *
 * '''The schema of a table is changed by a write only as its rows say''' (ADR-0025 §11). The rows of
 * each attempt are shaped against the table as it is when the attempt starts, and a write merges
 * into the schema of its table only where its shape changes the table, whatever the session is
 * set to. Delta checks the rows against the table, and refuses what does not fit.
 *
 * '''Type widening is turned on by the first write that widens a column''' (ADR-0025 §4), where
 * the table does not say it, in a commit of its own, just before the commit of the rows: after
 * every check of the run that may keep the rows from being written, and after their shape, which
 * may refuse them. It is never set again where it is on, nor where it is set off.
 *
 * '''Change data is turned on for a table whose rows another layer follows''' (ADR-0028 §2):
 * Bronze, for a source that has a table of Silver, which reads the table by the versions of its
 * commits. The write that makes the table makes it with it. For a table that is there and says
 * nothing of it, it is turned on as type widening is: in a commit of its own, just before that
 * of the rows and after their shape, which may refuse them. It is never set again where it is
 * on, and never turned on where an operator set it off; and no write turns it off.
 *
 * '''Change data takes three names of columns''' (`TableShape.ChangeDataColumns`), case aside.
 * It is not turned on for a table that has a column of one of them, nor for one whose rows bring
 * it, the rows of the batch that makes the table among them: the rows are written to a table
 * without it, and the layer that follows the table reads it whole. Rows that would bring a column
 * of one of them to a table that keeps its change data, whatever writes them, are refused before
 * the write: Delta does not write them, and a read of the change data would give the column
 * twice.
 *
 * '''No write compacts its table''' (ADR-0031 §3). Every session of the engine has Delta's
 * compaction after a write off, and the session is obeyed whatever its table says. A table that
 * asks for it (`delta.autoOptimize.autoCompact`) is written as any other, and its run is told
 * so once: what puts the files of a table together is the command `compact`.
 *
 * '''A commit of rows shaped against the table names the version that they were shaped against'''
 * (ADR-0026), and so does the commit that turns type widening on for them, or change data: the LogStore refuses
 * either where a commit after that version may have changed the metadata or the protocol of the
 * table, which Delta does not look at where it is before the version that its own transaction
 * read. The refusal is a change of the table under the write, as a conflict of Delta is, and the
 * rows are shaped again. The rows of a quarantine are not shaped against their table, and name
 * no version.
 *
 * @param lake where every table written to must be
 * @param tables what is asked of a table about its batches, before the write and after it
 * @param context the context of the run that every batch given here is written by
 * @param afterShape what a test does once the rows of an attempt are shaped, before the write
 *   starts (`FaultHooks.afterShape`): nothing, outside tests
 * @param held what the commit of the rows of the write is held to (ADR-0032), and what a test
 *   does to the rows that it is given
 * @param warnings where a write says, beside the log of its run, what whoever started the run
 *   is to look at in its table: a table that asks to be compacted after each write (ADR-0033 §4)
 * @param ofQuarantines whether the tables written to are quarantines, which the command that
 *   compacts a table is told of (ADR-0033 §5): what a warning of one names the command with
 */
final class BatchWrite(
    lake: Lake,
    tables: DeltaTableTransactions,
    context: CommitContext,
    afterShape: () => Unit = () => (),
    held: BatchWrite.Held = BatchWrite.Held.Nothing,
    warnings: TableWarnings = TableWarnings.InTheLogAlone,
    ofQuarantines: Boolean = false
) {
  import BatchWrite._

  /**
   * Appends rows that are the same whatever the table is, and change nothing of it: those of a
   * quarantine, whose table is the engine's.
   *
   * @param rows the rows as they are to be in the table. They are computed by the write, and
   *   again if the write is tried again
   * @param properties the properties of Delta (`delta.`) that the table is made with, if this
   *   write makes it: a table that is there keeps its own
   * @throws RunFailedException as `appendShaped`
   */
  def append(
      table: TableLocation,
      batch: Batch,
      rows: DataFrame,
      properties: Map[String, String] = Map.empty
  ): Result = writeOf(table, batch, properties, shapedAgainstTheTable = false)(_ => Shaped(rows))

  /**
   * @param properties the properties of Delta (`delta.`) that the table is made with, if this
   *   write makes it: a table that is there keeps its own
   * @param shape the rows of an attempt, given the schema of the table when the attempt starts
   *   (none, where there is no table yet), and what they change of it. It is asked at every
   *   attempt, and may refuse the table as it is then, with a `RunFailedException`
   * @param changeData whether the table is to keep the data of its changes, for another layer
   *   to read it by its versions: it is turned on where the table does not say, and a table
   *   that this write makes is made with it, unless the table or the rows have a column under a
   *   name that change data takes
   * @throws RunFailedException a permanent failure: a table outside the lake, or one that
   *   forgets its transactions; rows that the table does not take as they are, or that their
   *   shape refuses; rows that would bring a column under a name that change data takes to a
   *   table that keeps it; a batch that another writer of the same sequence got ahead of
   *   without writing it. A conflict: a table whose schema or protocol others kept changing, into
   *   one that the shape takes each time
   */
  def appendShaped(
      table: TableLocation,
      batch: Batch,
      properties: Map[String, String],
      changeData: Boolean = false
  )(
      shape: Option[StructType] => Shaped
  ): Result =
    writeOf(table, batch, properties, shapedAgainstTheTable = true, changeData = changeData) {
      now => shape(now.map(_.schema))
    }

  /**
   * Writes rows in place of those that the table has of the source of the batch: all of them,
   * whatever batch wrote them (ADR-0028 §9).
   *
   * @param partitionBy the columns that the table is partitioned by, if this write makes it. A
   *   table that is there is partitioned as it is, and one that is partitioned another way
   *   refuses the write
   * @param shape as for `appendShaped`, given the table as it is when the attempt starts: its
   *   partitioning with its schema
   * @throws RunFailedException as `appendShaped`
   */
  def inPlaceOfItsSource(
      table: TableLocation,
      batch: Batch,
      partitionBy: Seq[String],
      properties: Map[String, String] = Map.empty
  )(shape: Option[TableShape] => Shaped): Result =
    writeOf(
      table,
      batch,
      properties,
      shapedAgainstTheTable = true,
      Way.InPlaceOfItsSource(partitionBy)
    )(shape)

  /**
   * Writes rows in place of every row of a table that the source of the batch alone writes
   * (ADR-0028 §9): an overwrite of the whole table, refused where the table has a row of another
   * source, by what its own transaction reads. Rows whose shape gives a column another type
   * (`SchemaChange.replacesSchema`) give the table the schema of their rows. A table that is
   * partitioned another way is first given the partitioning of the write, in a commit of its own
   * that writes every row of the table again.
   *
   * @param partitionBy the columns that the table is to be partitioned by
   * @param refusal what the write is refused with where the table has a row of another source:
   *   why, and the way on, with nothing in it that ends a line
   * @param properties as for `append`: of the table that this write makes, and of no other
   * @param shape as for `inPlaceOfItsSource`
   * @throws RunFailedException as `appendShaped`, and a permanent failure for a table that has a
   *   row of another source
   */
  def inPlaceOfTheTable(
      table: TableLocation,
      batch: Batch,
      partitionBy: Seq[String],
      refusal: String,
      properties: Map[String, String] = Map.empty
  )(shape: Option[TableShape] => Shaped): Result =
    writeOf(
      table,
      batch,
      properties,
      shapedAgainstTheTable = true,
      Way.Whole(partitionBy, refusal)
    )(shape)

  /**
   * Writes rows in place of all that the table has, with the schema that they have, whatever the
   * table had: what a table that holds the rows of one batch at a time is written by, the
   * staging of a batch (`Staging`). One commit, under the transaction of the batch, which takes
   * away every row that the table had and gives it the columns of these. The rows are not
   * shaped against the table, and name no version of it; and they are not asked for where the
   * table has the batch already.
   *
   * @param properties as for `append`
   * @param rows the rows, with what their commit says of them: asked at every attempt, and never
   *   where the table has the batch
   * @throws RunFailedException as `appendShaped`
   */
  def inPlaceOfAll(table: TableLocation, batch: Batch, properties: Map[String, String])(
      rows: => Shaped
  ): Result =
    writeOf(table, batch, properties, shapedAgainstTheTable = false, Way.InPlaceOfAll)(_ => rows)

  /**
   * Merges rows into those that the table has of the source of the batch (ADR-0028 §4): each row
   * given is of one key, and no two of one.
   *
   * @param how which row of the table a row given is of, and whether it is after it
   * @param shape as for `appendShaped`, of the table as an attempt finds it, with the version
   *   that its commit names as its base: what the rows say of the rows of the table, as how
   *   many of them are not after the row of their key (`Shaped.notAfter`), is of that version.
   *   It is the caller's to refuse a table that is not there: a merge makes none
   * @return `Merged`, for a batch that this write committed
   * @throws RunFailedException as `appendShaped`
   * @throws IllegalStateException for rows that widen a column of the table, which no merge
   *   does, and for a session that names a transaction already
   */
  def merged(table: TableLocation, batch: Batch, how: Merge)(
      shape: Option[TableShape] => Shaped
  ): Result =
    writeOf(table, batch, Map.empty, shapedAgainstTheTable = true, Way.ByMerge(how)) { now =>
      val shaped = shape(now)
      // Type widening is turned on for rows that widen, and a `MERGE` that is not told to evolve
      // would cast them to the type of the table, with whatever does not fit lost.
      if (shaped.change.widens)
        throw new IllegalStateException(
          s"the rows of ${batch.id} widen ${widenings(shaped.change)} of the table at " +
            s"${table.uri}, and they are merged into it: a merge widens no column"
        )
      shaped
    }

  /**
   * @param shapedAgainstTheTable whether the rows are shaped against the table, and the commits
   *   of the write name the version that they were shaped against (ADR-0026)
   * @param way how the rows come to be in the table
   */
  private def writeOf(
      table: TableLocation,
      batch: Batch,
      properties: Map[String, String],
      shapedAgainstTheTable: Boolean,
      way: Way = Way.Append,
      changeData: Boolean = false
  )(shape: Option[TableShape] => Shaped): Result = {
    require(
      context.runId == batch.run.uuid,
      s"the batch is written by run ${batch.run}, and the context is of ${context.runId}"
    )
    require(
      properties.keys.forall(_.startsWith(TableProperty)),
      s"a property of a table of Delta starts with $TableProperty"
    )
    lake.confine(table)
    attempts(
      table,
      batch,
      shape,
      properties,
      shapedAgainstTheTable,
      way,
      changeData,
      conflicts = 0,
      turned = Turned.Nothing
    )
  }

  private def has(table: TableLocation, batch: BatchId): Boolean =
    tables.lastVersion(table, batch.app).exists(_ >= batch.seq.value)

  /**
   * Says that a table that the run writes to asks Delta to compact it after each write, and
   * that the run does not (ADR-0033 §4): once for each table of the run, whatever it writes to
   * it and however often it tries, which the run keeps count of and no writer does
   * (`TableWarnings.firstOf`), in the log of the run and to whoever started it, who is the one
   * to take the property away or to run the command.
   */
  private def notCompacted(table: TableLocation, batch: Batch): Unit =
    if (warnings.firstOf(table.uri)) {
      val asks = s"the table at ${table.uri} asks to be compacted after each write to it " +
        s"(${TableShape.AutoCompactProperty}), and the engine does not"
      val instead = "Delta would compact the table at almost every run, in the time of its " +
        "batch. What puts the files of a table together is the command compact, for " +
        (if (ofQuarantines)
           "the source that the quarantine is of and its layer (compact --source <id> " +
             "--layer <layer> --quarantine)"
         else "a source that writes it and its layer (compact --source <id> --layer <layer>)")
      log.warn(
        s"$asks: the run ${batch.run} writes ${batch.id} to it and compacts nothing, as " +
          s"every run does. $instead"
      )
      warnings.say(s"$asks: no run compacts a table after it writes to it. $instead")
    }

  @tailrec
  private def attempts(
      table: TableLocation,
      batch: Batch,
      shape: Option[TableShape] => Shaped,
      properties: Map[String, String],
      shapedAgainstTheTable: Boolean,
      way: Way,
      changeData: Boolean,
      conflicts: Int,
      turned: Turned
  ): Result =
    // Asked before every attempt: Delta skips a write that the table has without a word, and
    // what this write did is told by what the table said before it.
    if (has(table, batch.id)) AlreadyThere(tables.committedAt(table, batch.id))
    else {
      // Shaped against the table as it is now, which another writer may have changed since the
      // attempt before (ADR-0025 §10). A shape that the table as it is now refuses ends the
      // write here, for good.
      val now = tables.shapeOf(table)
      if (now.exists(_.asksToBeCompacted)) notCompacted(table, batch)
      val against = now.map(_.schema)
      val base = Option.when(shapedAgainstTheTable)(now.fold(TableShape.NoTable)(_.version))
      val shaped = shape(now)
      // The schema of the rows is given to the table only by an overwrite of the whole table.
      if (shaped.change.replacesSchema && !way.isInstanceOf[Way.Whole])
        throw new IllegalStateException(
          s"the rows of ${batch.id} give the table at ${table.uri} another schema, and they are " +
            "not written in place of every row of it"
        )
      // Before anything is changed of the table for the batch, the commits that a write makes
      // before that of its rows among them: a batch whose commit would not be read back is
      // refused with the table as it was (ADR-0037 §3).
      readBack(table, batch, saidBy(batch, shaped, way).text)
      afterShape()
      // A column of the rows under a name that change data takes, which the table does not have,
      // case aside. A table that keeps change data has one only under another case, as an
      // operator made it, and Delta writes to it.
      val named = TableShape.changeDataColumnsIn(shaped.rows.schema)
      val brought =
        named.filterNot(name => now.exists(_.schema.fieldNames.exists(_.equalsIgnoreCase(name))))
      if (brought.nonEmpty && now.exists(_.changeData == TableShape.Setting.On))
        throw RunFailedException.permanent(
          s"the rows of ${batch.id} have ${columns(brought)}, under a name that change data " +
            s"takes (${TableShape.ChangeDataColumns.mkString(", ")}, case aside), and the " +
            s"table at ${table.uri} keeps its change data: Delta does not write such a " +
            "column to it, and a read of its change data would give the column twice. Nothing " +
            "was written. The batch stays planned, and is written once a rename gives the " +
            "column of the source another column of Bronze (schema.renames), or the policy of " +
            "the source rescues a column that the table does not have (on_new_column: rescue)"
        )
      // Change data is turned on for a table that is there, where the write asks for it: one
      // that is not there is made with it. Delta takes the option for a table that the write
      // makes, and for no other.
      val feed = now.filter(_ => changeData).map(changeDataFor(table, batch, shaped, _))
      // A table that the write makes is made with the columns that it keeps statistics of
      // said, where the rows say any (ADR-0035): those of them that the rows have.
      val keeping =
        TableShape.statisticsOf(shaped.statistics, shaped.rows.schema, way.partitionedBy)
      val withStatistics =
        if (now.nonEmpty || keeping.isEmpty) properties
        else
          properties + (TableShape.StatisticsProperty -> TableShape.statisticsWith(None, keeping))
      val made =
        if (!changeData || now.nonEmpty) withStatistics
        else if (named.isEmpty) withStatistics + (TableShape.ChangeDataProperty -> "true")
        else {
          log.info(
            s"the table at ${table.uri} is made by ${batch.id} without change data, which its " +
              s"source has a layer for: its rows have ${columns(named)}, under a name that " +
              "change data takes, and the layer reads the table whole"
          )
          withStatistics
        }
      // Type widening is turned on only for rows that widen a column, which needs a table, and
      // that do not give the table their schema. Not where turning change data on lost to another
      // writer: the table is looked at again.
      val widening =
        if (feed.exists(_ != Turning.AsItIs)) None
        else
          now
            .filter(_ => shaped.change.widens && !shaped.change.replacesSchema)
            .map(typeWideningFor(table, batch, shaped, _))
      // The columns that a table which is there keeps statistics of are said, or more of them,
      // after change data and type widening, and before the table is given another partitioning,
      // which Delta refuses of a table that says a column that it would be partitioned by.
      val statistics =
        if (Seq(feed, widening).flatten.forall(_ == Turning.AsItIs))
          now.map(statisticsFor(table, batch, shaped, way, _))
        else None
      // A table that an overwrite of the whole table finds partitioned another way is given the
      // partitioning of the write first, after every other change of its own.
      val repartitioning = way match {
        case whole: Way.Whole
            if Seq(feed, widening, statistics).flatten.forall(_ == Turning.AsItIs) =>
          now
            .filterNot(there =>
              TableShape.samePartitioning(there.partitionColumns, whole.partitionBy)
            )
            .map(repartitionFor(table, batch, whole, shaped, _))
        case _ => None
      }
      (feed, widening, repartitioning) match {
        case _ if statistics.contains(Turning.TurnedOn) =>
          attempts(
            table,
            batch,
            shape,
            properties,
            shapedAgainstTheTable,
            way,
            changeData,
            conflicts,
            turned
          )
        // Turned on by this write, in a commit of its own: the rows are shaped again against the
        // table that it left. Named against the version before it, their commit would be refused
        // for the change that this one made.
        case (Some(Turning.TurnedOn), _, _) =>
          attempts(
            table,
            batch,
            shape,
            properties,
            shapedAgainstTheTable,
            way,
            changeData,
            conflicts,
            turned.copy(changeData = true)
          )
        case (_, Some(Turning.TurnedOn), _) =>
          attempts(
            table,
            batch,
            shape,
            properties,
            shapedAgainstTheTable,
            way,
            changeData,
            conflicts,
            turned.copy(typeWidening = true)
          )
        case (_, _, Some(Turning.TurnedOn)) =>
          attempts(
            table,
            batch,
            shape,
            properties,
            shapedAgainstTheTable,
            way,
            changeData,
            conflicts,
            turned.copy(repartitioned = way match {
              case whole: Way.Whole =>
                now.map(there => Repartitioned(there.partitionColumns, whole.partitionBy))
              case _ => None
            })
          )
        case _ =>
          val lost = Seq(feed, widening, repartitioning, statistics).flatten.collectFirst {
            case Turning.Lost(conflict) => conflict
          }
          lost.orElse(attempt(table, batch, shaped, against, base, made, way)) match {
            case None =>
              // The table is asked for the batch after the write: where it is, and how many rows
              // its commit counted. For rows that are read from their source as they are
              // written, it is the one count there is.
              val commit = tables.commit(table, batch.id).getOrElse {
                throw new IllegalStateException(
                  s"${batch.id} was written to ${table.uri}, and no commit of its log holds it"
                )
              }
              // Delta skips a write under a number that its table has, without a word: where
              // another writer committed the batch after this write asked the table for it, the
              // commit that holds the batch is the other's, and says so. The batch is there,
              // and this write did not put it there: whoever asked looks at whose it is before
              // taking it (ADR-0037 §8). A commit that says no run that is read is another's
              // as well, in the table of the rows, a quarantine and where a batch keeps its
              // rows alike: the commit of a write says its run, and is read back for it before
              // it is made (`readBack`).
              val anothers = !commit.run.contains(batch.run)
              if (anothers) AlreadyThere(Some(commit.version))
              else
                way match {
                  case _: Way.ByMerge =>
                    Merged(
                      commit.version,
                      conflicts,
                      commit.rows,
                      saidBy(batch, shaped, way).schema,
                      commit.rowsGiven,
                      shaped.notAfter.filter(counted =>
                        stillSo(tables, table, batch.id, batch.source, counted.late, commit)
                      )
                    )
                  case _: Way.ByWriter =>
                    Written(
                      commit.version,
                      conflicts,
                      commit.rows,
                      saidBy(batch, shaped, way).schema,
                      turned.typeWidening,
                      turned.changeData,
                      turned.repartitioned
                    )
                }

            // Another writer committed under the name of this sequence while the batch was
            // written: a run that lost its lease and went on, or this one, if it is the one that
            // lost it. It is never tried again (ADR-0010). If the table has the batch, the other
            // wrote the same plan, and the batch is there.
            case Some(e: ConcurrentTransactionException) =>
              if (has(table, batch.id)) AlreadyThere(tables.committedAt(table, batch.id))
              else
                throw RunFailedException.permanent(
                  s"another writer committed to ${table.uri} under ${batch.id.app} while " +
                    s"${batch.id} was written, and the table does not have the batch: two " +
                    "writers of one sequence, which the lease of the source is there to prevent",
                  e
                )

            // The table was made, or its schema or protocol changed, after this write looked at
            // it: another source of the same table, most often making it at the same moment, or
            // turning type widening on as this one was. The rows are shaped again against the
            // table as it is now, by the policy of their source, and written again
            // (ADR-0025 §10, ADR-0026).
            case Some(_) if conflicts < Retries =>
              attempts(
                table,
                batch,
                shape,
                properties,
                shapedAgainstTheTable,
                way,
                changeData,
                conflicts + 1,
                turned
              )

            // A table that keeps changing under the write, each time into one that the policy of
            // the source takes: a conflict, which the run tries again within its budget, from
            // where it is durable (ADR-0022 §4, §5), and which ends it in 3 once the budget is
            // spent. A table that the policy refuses has ended the write above, for good.
            case Some(e) =>
              throw RunFailedException.conflict(
                s"the schema or the protocol of the table at ${table.uri} was changed by " +
                  s"another writer under ${batch.id}, ${conflicts + 1} times in a row, and " +
                  s"nothing of the batch was written: ${firstLine(e.getMessage)}",
                e
              )
          }
      }
    }

  /**
   * Turns change data on for a table that is there, if the table does not say: by the property
   * of the table, in a commit of its own, inside the context of the run, as type widening is
   * turned on (`typeWideningFor`). The commit names the version of `shape` as its base
   * (ADR-0026): where another writer turned it on, or an operator set it off, after that
   * version, it is refused, and the table is looked at again.
   *
   * A table where an operator set it off is left so: the engine never sets on what an operator
   * set off, and the layer that follows the table reads it whole (ADR-0028 §2). So is a table
   * that has, or whose rows bring, a column under a name that change data takes, which Delta
   * would refuse to turn it on for, or to write to it once it is on.
   */
  private def changeDataFor(
      table: TableLocation,
      batch: Batch,
      shaped: Shaped,
      shape: TableShape
  ): Turning = {
    val named = (TableShape.changeDataColumnsIn(shape.schema) ++
      TableShape.changeDataColumnsIn(shaped.rows.schema)).distinct
    shape.changeData match {
      case TableShape.Setting.On => Turning.AsItIs
      case TableShape.Setting.Off =>
        log.info(
          s"the table at ${table.uri} has change data set off (${TableShape.ChangeDataProperty} " +
            s"is not true), as an operator sets it: ${batch.id} does not set it on again"
        )
        Turning.AsItIs
      case TableShape.Setting.Unset if named.nonEmpty =>
        log.info(
          s"change data is not turned on for the table at ${table.uri} by ${batch.id}, which " +
            s"its source has a layer for: the table or its rows have ${columns(named)}, under a " +
            "name that change data takes, and the layer reads the table whole"
        )
        Turning.AsItIs
      case TableShape.Setting.Unset =>
        try {
          context.basedOn(table.uri, shape.version) {
            setOn(table, batch, shaped, TableShape.ChangeDataProperty, TableChange.ChangeData)
          }
          log.info(
            s"change data was turned on for the table at ${table.uri} by the run ${batch.run}, " +
              s"for ${batch.id}, whose source has a layer that follows the table by its versions"
          )
          Turning.TurnedOn
        } catch {
          case e @ (_: ProtocolChangedException | _: MetadataChangedException) =>
            Turning.Lost(e)
          case e: Exception if changedSinceBase(e) => Turning.Lost(e)
          // A column under a name that change data takes, which another writer brought to the
          // table after this one looked at it: Delta says so of the table as its own transaction
          // read it, before the commit. The table is looked at again, and left as it is.
          case e: Exception if changeDataColumnRefused(e) => Turning.Lost(e)
        }
    }
  }

  /**
   * The rows of an overwrite of the whole table, with what refuses it where the table has a row
   * of another source than that of the batch: a read of the table by the overwrite, which Delta
   * makes when the overwrite is run, by its transaction (`DeltaReplaceWhereContractSpec`), and
   * which raises the refusal for the first such row that it finds. It adds no row: where it
   * finds none, it is a read of the files of other sources, which a table partitioned by
   * `_source_id` has none of.
   */
  private def guarded(
      table: TableLocation,
      batch: Batch,
      shaped: Shaped,
      whole: Way.Whole
  ): DataFrame = {
    val others = shaped.rows.sparkSession.read
      .format("delta")
      .load(table.uri)
      .where(!(col(EngineColumns.SourceId) <=> lit(batch.source.value)))
      .limit(1)
    shaped.rows.union(others.select(shaped.rows.schema.fields.toSeq.map { field =>
      raise_error(lit(Raised + whole.refusal)).cast(field.dataType).as(field.name)
    }: _*))
  }

  /**
   * Gives a table that a batch overwrites whole the partitioning of the write, where it has
   * another: in a commit of its own before that of the rows, an overwrite of the whole table with
   * every row that it has, read whole and as it is, of every source, under the schema that it
   * has, which Delta asks of another partitioning (`overwriteSchema`). It takes no row away. It is
   * made inside the context of the run and named against the version of `shape` (ADR-0026), as
   * type widening is turned on, and says the run and the batch that it is made for, and what it
   * changes (`CommitMetadata`). The rows of the batch are then shaped again, against a table
   * of their partitioning. Delta does not let an overwrite that changes the partitioning of its
   * table read it by a column that partitioned it before, which the overwrite of the rows does to
   * find a row of another source (`DeltaReplaceWhereContractSpec`).
   */
  private def repartitionFor(
      table: TableLocation,
      batch: Batch,
      whole: Way.Whole,
      shaped: Shaped,
      shape: TableShape
  ): Turning =
    try {
      context.basedOn(table.uri, shape.version) {
        BatchWrite
          .inPlaceOfEveryRow(
            shaped.rows.sparkSession.read.format("delta").load(table.uri).write.format("delta")
          )
          .partitionBy(whole.partitionBy: _*)
          .option("overwriteSchema", "true")
          .option(
            CommitMetadata.WriteOption,
            CommitMetadata(
              batch.run,
              batch.source,
              batch.id,
              tableChange = Some(TableChange.Partitioning)
            ).text
          )
          .save(table.uri)
      }
      log.info(
        s"the table at ${table.uri} was partitioned by ${TableShape.partitioning(whole.partitionBy)} in " +
          s"place of ${TableShape.partitioning(shape.partitionColumns)} by the run ${batch.run}, for " +
          s"${batch.id}, which overwrites it whole: in a commit of its own, which writes every " +
          "row of the table again"
      )
      Turning.TurnedOn
    } catch {
      case e @ (_: ProtocolChangedException | _: MetadataChangedException) => Turning.Lost(e)
      case e: Exception if changedSinceBase(e) => Turning.Lost(e)
    }

  /** Columns by their names, with nothing in them that ends a line. */
  private def columns(names: Seq[String]): String =
    (if (names.size == 1) "the column " else "the columns ") +
      names.map(Text.printable).mkString(", ")

  /**
   * Turns type widening on for rows that widen a column of the table, if the table does not have
   * it: by the property of the table, in a commit of its own, inside the context of the run, so
   * that the LogStore records the run in its entry and holds it to the epoch of the run. Set
   * where it is set already, it would commit the metadata again, and fail every write in course
   * on the table (P9.1).
   *
   * The commit names the version of `shape` as its base (ADR-0026): where another writer turned
   * it on, or an operator set it off, after that version, it is refused, and the shape is read
   * again. The engine never sets on what an operator set off after it looked.
   *
   * @throws RunFailedException a permanent failure, for a table where it is set off
   */
  private def typeWideningFor(
      table: TableLocation,
      batch: Batch,
      shaped: Shaped,
      shape: TableShape
  ): Turning = shape.typeWidening match {
    case TableShape.TypeWidening.On => Turning.AsItIs
    case TableShape.TypeWidening.Off =>
      throw RunFailedException.permanent(
        s"the rows of ${batch.id} widen ${widenings(shaped.change)}, and the table at " +
          s"${table.uri} has type widening set off (${TableShape.TypeWideningProperty} is not " +
          "true), as an operator sets it. The engine does not set it on again, and nothing " +
          "was written. The batch stays " +
          "planned, and is written once the table has it on, or a rename gives the column of " +
          "the source a new column of Bronze (schema.renames)"
      )
    case TableShape.TypeWidening.Unset =>
      try {
        context.basedOn(table.uri, shape.version) {
          setOn(table, batch, shaped, TableShape.TypeWideningProperty, TableChange.TypeWidening)
        }
        log.info(
          s"type widening was turned on for the table at ${table.uri} by the run ${batch.run}, " +
            s"for ${batch.id}, which widens ${widenings(shaped.change)}"
        )
        Turning.TurnedOn
      } catch {
        case e @ (_: ProtocolChangedException | _: MetadataChangedException) =>
          Turning.Lost(e)
        case e: Exception if changedSinceBase(e) => Turning.Lost(e)
      }
  }

  /**
   * Has a table that is there say the columns that it keeps statistics of, where the rows of a
   * source want them of a column that the table has and does not say (ADR-0035): by the
   * property of the table, in a commit of its own, inside the context of the run, as type
   * widening is turned on (`typeWideningFor`), and named against the version of `shape`
   * (ADR-0026).
   *
   * What the table said stays, and the columns are added to it. A table is written by more than
   * one source, each with its keys and the columns that it says; and what an operator added is
   * the operator's. A table that said nothing kept statistics of its first columns, whatever
   * they held, and from here on keeps them of these alone: the files that it has keep the ones
   * that they were written with, until they are written again.
   *
   * But for a column that the source of the rows says is of a person, or hides
   * (`Shaped.noStatistics`), which the table says no longer: one that the source came to say
   * so of after the table was told, as a key that turns out to be a number of a person. No
   * source of the table asks for statistics of it then, which the configuration refuses of
   * two sources of one table. The files that the table has keep the least and the greatest of
   * the column that they were written with, until they are written again, as an erasure
   * writes those of the rows that it deletes.
   *
   * A column that the rows bring to the table with this write is not one that the table has
   * yet, and Delta refuses a table that names it: the next write to the table says it.
   *
   * An overwrite of the whole table may leave it without a column that it says, or with the
   * column under a type that Delta keeps no statistics of, or partitioned by it, and Delta
   * refuses the overwrite then (`DeltaErasureContractSpec`). So what the table said and could
   * not say after the write is taken out of what it says here, before it, and no column is
   * added that the table could not say after it.
   */
  private def statisticsFor(
      table: TableLocation,
      batch: Batch,
      shaped: Shaped,
      way: Way,
      shape: TableShape
  ): Turning =
    if (shaped.statistics.isEmpty) Turning.AsItIs
    else {
      // The table as the write leaves it, where it is not as it is: its partitioning, and its
      // schema where the rows give it theirs.
      val after = way match {
        case whole: Way.Whole =>
          Some(
            (if (shaped.change.replacesSchema) shaped.rows.schema else shape.schema) ->
              whole.partitionBy
          )
        case _ => None
      }
      def saidAfter(entry: String): Boolean = after.forall { case (schema, partitionedBy) =>
        TableShape.canSayStatisticsOf(entry, schema, partitionedBy)
      }
      def ofAPerson(entry: String): Boolean =
        shaped.noStatistics.exists(TableShape.statisticsWithin(entry, _))
      val kept = shape.statistics.map(_.filter(entry => saidAfter(entry) && !ofAPerson(entry)))
      val added = TableShape
        .statisticsNotSaid(
          shape.statistics,
          TableShape.statisticsOf(shaped.statistics, shape.schema, shape.partitionColumns)
        )
        .filter(column => saidAfter(TableShape.statisticsName(column)))
      val dropped = shape.statistics.toSeq.flatten.filterNot(saidAfter)
      val hidden = shape.statistics.toSeq.flatten.filter(saidAfter).filter(ofAPerson)
      if (added.isEmpty && dropped.isEmpty && hidden.isEmpty) Turning.AsItIs
      else
        try {
          context.basedOn(table.uri, shape.version) {
            set(
              table,
              batch,
              shaped,
              TableShape.StatisticsProperty,
              TableShape.statisticsWith(kept, added),
              TableChange.Statistics
            )
          }
          val drops = Option.when(dropped.nonEmpty)(
            s"says no longer that it keeps statistics of ${columns(dropped)}, which it could " +
              s"not say once ${batch.id} has overwritten it whole"
          )
          val adds = Option.when(added.nonEmpty)(
            s"keeps statistics of ${columns(added)} from here on" +
              shape.statistics.fold(
                ", and of no other column: it said none, and kept them of its first columns"
              )(_ => s", besides the ${kept.fold(0)(_.size)} that it said")
          )
          val hides = Option.when(hidden.nonEmpty)(
            s"says no longer that it keeps statistics of ${columns(hidden)}, which the source " +
              s"${batch.source} says now ${if (hidden.size == 1) "is" else "are"} of a person, " +
              "or hides: the files that it has keep those that they were written with, " +
              "until they are written again"
          )
          log.info(
            s"the table at ${table.uri} ${(drops ++ hides ++ adds).mkString(", and ")}. Said by the " +
              s"run ${batch.run}, for ${batch.id}"
          )
          Turning.TurnedOn
        } catch {
          case e @ (_: ProtocolChangedException | _: MetadataChangedException) =>
            Turning.Lost(e)
          case e: Exception if changedSinceBase(e) => Turning.Lost(e)
        }
    }

  /**
   * The columns and the fields within them that a change widens, each from its type to the other:
   * names and types only, with nothing in them that ends a line.
   */
  private def widenings(change: SchemaChange): String = {
    def typed(dataType: DataType): String = Text.printable(dataType.sql)
    (change.widened.map(w =>
      s"${Text.printable(w.column)} from ${typed(w.from)} to ${typed(w.to)}"
    ) ++
      change.within.widened.map(w => s"${w.at.shown} from ${typed(w.from)} to ${typed(w.to)}"))
      .mkString(", ")
  }

  /** A path as a name of a table of Delta in SQL: quoted, a grave accent in it written twice. */
  private def quoted(path: String): String = "`" + path.replace("`", "``") + "`"

  /**
   * Sets a property of a table on, in a commit of its own that says the run and the batch that
   * it is made for, and what it changes (`CommitMetadata`). A statement of SQL takes no option of
   * a write: what its commit says is set on the session of the rows for the statement alone, and
   * taken off when it returns, as a `MERGE` has it (`inTheSession`,
   * `DeltaUserMetadataContractSpec`).
   */
  private def setOn(
      table: TableLocation,
      batch: Batch,
      shaped: Shaped,
      property: String,
      change: TableChange
  ): Unit = set(table, batch, shaped, property, "true", change)

  /** As `setOn`, for a property that is given a value: a text, written as SQL writes one. */
  private def set(
      table: TableLocation,
      batch: Batch,
      shaped: Shaped,
      property: String,
      value: String,
      change: TableChange
  ): Unit = {
    val session = shaped.rows.sparkSession
    val said = CommitMetadata(batch.run, batch.source, batch.id, tableChange = Some(change)).text
    // A text of SQL with a backslash before each backslash and each quote of its own, read by
    // a session that is told to read it so for the statement alone, whatever its profile says:
    // the session is of one run, and of one write of it at a time.
    val text = value.replace("\\", "\\\\").replace("'", "\\'")
    val before = session.conf.getOption(TextsAsWritten)
    session.conf.set(TextsAsWritten, "false")
    try
      inTheSession(session, Seq(SaidByCommits -> said), s"${batch.id} sets $property on") {
        session
          .sql(s"ALTER TABLE delta.${quoted(table.uri)} SET TBLPROPERTIES ('$property' = '$text')")
          .collect(): Unit
      }
    finally before.fold(session.conf.unset(TextsAsWritten))(session.conf.set(TextsAsWritten, _))
  }

  /**
   * Runs `body` with `settings` set on `session` for it alone, and takes them off when it
   * returns, whatever it did. A setting is of a session, and every thread of the session sees it
   * (`DeltaUserMetadataContractSpec`): a session is of one run, and of one write of it at a time,
   * and none of the settings may be set before.
   *
   * @param what what is run, as a refusal says it: "<what> in"
   * @throws IllegalStateException for a session that has one of the settings already, with
   *   nothing run
   */
  private def inTheSession[A](session: SparkSession, settings: Seq[(String, String)], what: String)(
      body: => A
  ): A = {
    val set = settings.map(_._1).filter(session.conf.getOption(_).nonEmpty)
    if (set.nonEmpty)
      throw new IllegalStateException(
        s"the session that $what has ${set.mkString(", ")} set, and a write of the engine " +
          "sets them for itself alone, and takes them off: another write is in the session, " +
          "which is of one run, and of one write of it at a time. Nothing was written"
      )
    try {
      settings.foreach { case (setting, value) => session.conf.set(setting, value) }
      body
    } finally settings.foreach { case (setting, _) => session.conf.unset(setting) }
  }

  /**
   * Runs a write of a table in the context of the run, naming its base if it has one, and held to
   * what is expected of its commit and to what it is to say of itself, if anything is.
   */
  private def inContext[A](
      table: TableLocation,
      base: Option[Long],
      expected: Option[CommitContext.Expected],
      saying: Option[String]
  )(write: => A): A = {
    // Each of the three enters the context of the run; a base named inside an expectation keeps
    // it, as what the commit is to say keeps both, and an attribution would keep none.
    def counted(body: => A): A =
      expected.fold(context.attribute(body))(context.expecting(table.uri, _)(body))
    def held(body: => A): A =
      counted(saying.fold(body)(context.saying(table.uri, _)(body)))
    base.fold(held(write))(version => held(context.basedOn(table.uri, version)(write)))
  }

  /**
   * What the commit that holds the transaction of a batch says of itself: its run, its source
   * and its batch, what its rows change of the schema of the table, and the state of the
   * sequence after the batch, where the batch has one (ADR-0037 §1). And what each way of
   * writing says beside: the plan that the rows were made of, or how many of them came late.
   *
   * As it is said (`CommitMetadata.said`): a change of the schema that does not fit in what is
   * read of a commit is said by its counts, and whoever is told what the write changed is told
   * it so.
   */
  private def saidBy(batch: Batch, shaped: Shaped, way: Way): CommitMetadata = (way match {
    case _: Way.ByMerge =>
      CommitMetadata(
        batch.run,
        batch.source,
        batch.id,
        shaped.change,
        shaped.sourceClock,
        late = shaped.notAfter.map(_.late),
        state = batch.state
      )
    case _: Way.ByWriter =>
      CommitMetadata(
        batch.run,
        batch.source,
        batch.id,
        shaped.change,
        shaped.sourceClock,
        shaped.plan,
        state = batch.state
      )
  }).said

  /**
   * Refuses a commit that would say the state of its sequence in a way that nothing reads back
   * (ADR-0037 §3), before anything is written: a commit that holds the transaction of a batch and
   * says no state that can be read is a table that every run is refused. What a commit says of
   * itself is read within a limit (`CommitMetadata.stateOf`). What its rows change of the schema
   * of the table gives way to its counts where it does not fit, and the state never does: what
   * is refused here is a state that is itself beyond that limit, a watermark of tens of
   * thousands of characters or nested deeper than a commit is read to, which no connector of
   * the engine has.
   *
   * A commit that would not say its run is refused too, whatever the write: nothing of the
   * engine makes one, and a write that found it under its number would take it for another's.
   *
   * @throws RunFailedException a permanent failure. Nothing was written
   * @throws IllegalStateException for a commit that would not say its run
   */
  private def readBack(table: TableLocation, batch: Batch, says: String): Unit = {
    batch.state.foreach { state =>
      if (!CommitMetadata.stateOf(says).contains(state))
        throw RunFailedException.permanent(
          s"the commit of ${batch.id} to ${table.uri} would say the state of its sequence in " +
            s"${says.length} characters, and that is more than is read back of a commit, or a " +
            "state that is not read as it was said: the table would have a batch whose state " +
            "nothing can read. What the rows change of the schema of the table is said by its " +
            "counts where it is long, and the state is said whole: it is the watermark of the " +
            "sequence that is that long, or nested that deep. Nothing was written, and the " +
            "batch stays planned"
        )
    }
    // Whose a commit is goes by the run that it says (`attempts`): the commit of a write is
    // its own only if its run is read of it, with a state or with none.
    if (!CommitMetadata.runOf(says).contains(batch.run))
      throw new IllegalStateException(
        s"the commit of ${batch.id} to ${table.uri} would not say its run, ${batch.run}, in " +
          s"what is read back of it (${says.length} characters): nothing was written"
      )
  }

  /**
   * One write of the batch.
   *
   * @param against the schema of the table that the rows were shaped against
   * @param base the version of the table that the rows were shaped against, which the commit
   *   names (ADR-0026); none, for rows that are not shaped against the table
   * @return none, if Delta took it; the conflict that it lost to, if the table changed under it
   */
  private def attempt(
      table: TableLocation,
      batch: Batch,
      shapedOfTheAttempt: Shaped,
      against: Option[StructType],
      base: Option[Long],
      properties: Map[String, String],
      way: Way
  ): Option[Throwable] = {
    val shaped = shapedOfTheAttempt.copy(rows = held.given(shapedOfTheAttempt.rows))
    try {
      inContext(table, base, held.expected.map(way.counted), held.state.map(_.said)) {
        way match {
          case writer: Way.ByWriter =>
            val rows = writer match {
              case whole: Way.Whole if against.nonEmpty => guarded(table, batch, shaped, whole)
              case _ => shaped.rows
            }
            // In the commit that holds the transaction of the batch, and in no other of the
            // write (ADR-0037 §1).
            val says = saidBy(batch, shaped, way).text
            readBack(table, batch, says)
            val told = writer
              .of(rows.write.format("delta"), batch.source)
              .option("txnAppId", batch.id.app.value)
              .option("txnVersion", batch.id.seq.value)
              .option(CommitMetadata.WriteOption, says)
            // The schema of the rows, only where the shape gives a column another type, which an
            // overwrite of the whole table alone is given; else a merge into the schema of the
            // table, on only where the shape changes the table: Delta merges nothing that it did
            // not decide, a byte or a short that it would widen to an int by itself among them.
            (if (shaped.change.replacesSchema) told.option("overwriteSchema", "true")
             else told.option("mergeSchema", shaped.change.changesTable.toString))
              // Delta takes an option that is a property of a table for one of the table that the
              // write makes, and for nothing of a table that is there.
              .options(properties)
              .save(table.uri)
          case Way.ByMerge(how) => merge(table, batch, shaped, how)
        }
      }
      None
    } catch {
      // What refuses an overwrite of the whole table, read by its transaction: a row of another
      // source. Nothing was committed.
      case e: Exception if raisedBy(e).nonEmpty =>
        throw RunFailedException.permanent(raisedBy(e).getOrElse(""), e)
      case e @ (_: ConcurrentTransactionException | _: ProtocolChangedException |
          _: MetadataChangedException) =>
        Some(e)
      // The LogStore refused the commit: a commit after the version that the rows were shaped
      // against may have changed the table, before the version that Delta's transaction read.
      case e: Exception if changedSinceBase(e) =>
        Some(e)
      // What Delta says of rows that bring a column under a name that change data takes to a
      // table that keeps it, before the commit: another writer turned it on after this one looked
      // at the table, which is a change of the table under the write. The rows are looked at
      // again against the table as it is, and refused.
      case e: Exception if changeDataColumnRefused(e) =>
        Some(e)
      // What Delta says of rows before it writes one: columns that the table does not have,
      // of another type, or under names that it does not take. Where the table is not the one
      // that the rows were shaped against, another writer changed it between the two: its
      // transaction read the table as the other left it, and found the rows of another shape,
      // a column that the other widened among them. That is a change of the table under the
      // write, as a conflict is, and the rows are shaped again (ADR-0025 §10).
      case e: AnalysisException if tables.schemaOf(table) != against =>
        Some(e)
      case e: AnalysisException =>
        throw RunFailedException.permanent(
          s"the table at ${table.uri} does not take the rows of ${batch.id} as they are, and " +
            s"nothing was written: ${firstLine(e.getMessage)}",
          e
        )
      // What Delta says of rows that need a feature that the table does not have, which is no
      // analysis: a date widened to a timestamp without a zone, where the table does not have
      // that type (P9.1). The shape of the rows makes no such change; were one to come, it is
      // somebody's to look at, and not a mistake of the application (70).
      case e: DeltaTableFeatureException =>
        throw RunFailedException.permanent(
          s"the table at ${table.uri} does not have a feature of Delta that the rows of " +
            s"${batch.id} need, and nothing was written: ${firstLine(e.getMessage)}",
          e
        )
    }
  }

  /**
   * One `MERGE` of the rows of a batch into those that the table has of its source, in the
   * session of the rows.
   *
   * '''The condition''' is the source of the batch, as a literal, and the key: the `MERGE` looks
   * at no row of another source, and where the table is partitioned by `_source_id` it reads and
   * writes the files of its source alone (ADR-0028 §7). The id of a source is given as a value,
   * and is no text of SQL.
   *
   * '''Every column of the rows is given by its name''', to a row that is changed and to one that
   * is added, and nothing by `*`: the rows are those of their shape, which has every column of
   * the table, and every field within one. The `MERGE` is told to evolve the schema only where the
   * shape adds a column, or a field within one (ADR-0027), which is then added in the commit of
   * the rows (ADR-0028 §12): told always, Delta would decide what the shape did not. Not told, it
   * refuses a field more within a struct (`DeltaMergeContractSpec`).
   *
   * '''The transaction and what the commit says''' are set on the session just before the
   * `MERGE` is run, and taken off when it returns: committed, skipped because the table had it,
   * or failed (ADR-0028 §5).
   *
   * '''A row given whose values are those of its row is not written''' (`Merge.unlessTheSame`,
   * P12.0), where the merge says so: it is given, and its commit counts it as neither added nor
   * changed. It is told by the shape of the rows, which has every column of the table, each of
   * the type that the table has, but where the shape changes it.
   *
   * '''Rows that are fixed are not copied by Delta''' (`Merge.fixed`): what the session says of
   * copies is set for the `MERGE` alone, in the same way, and given back as it was when it
   * returns, whatever a profile set it to. A copy would be of a copy: the same rows, once more on
   * the disks of the executors, and a job more for every batch. Delta keeps its copy for its own
   * loss alone, which it tries again for; a copy of the run that is lost fails the batch, which
   * a copy of Delta made from it would not mend.
   *
   * @throws IllegalStateException for a session that has one of the settings already
   */
  private def merge(table: TableLocation, batch: Batch, shaped: Shaped, how: Merge): Unit = {
    val session = shaped.rows.sparkSession
    def ofTheTable(name: String): Column = col(s"${Merge.Table}.${quoted(name)}")
    def ofTheRows(name: String): Column = col(s"${Merge.Given}.${quoted(name)}")
    val on = Merge.sameKey(batch.source, how.keys)
    val values = shaped.rows.columns.toSeq.map(name => quoted(name) -> ofTheRows(name)).toMap
    // Of the shape of this attempt, which a table changed under it makes again.
    val matched = how.unlessTheSame.fold(how.after) { same =>
      val apart = same.apartFrom ++ how.keys + EngineColumns.SourceId
      val change = shaped.change
      val other = change.within.added.map(_.at.column) ++ change.within.widened.map(_.at.column) ++
        change.widened.map(_.column) ++ change.retyped.map(_.column)
      how.after && !SameValues.of(
        shaped.rows.schema.fields.toSeq.filterNot(field => apart.contains(field.name)),
        added = change.added.map(_.name).toSet,
        other = other.toSet,
        ofTheTable,
        ofTheRows
      )
    }
    val clauses = DeltaTable
      .forPath(session, table.uri)
      .as(Merge.Table)
      .merge(shaped.rows.as(Merge.Given), on)
      .whenMatched(matched)
      .update(values)
      .whenNotMatched()
      .insert(values)
    val adds = shaped.change.added.nonEmpty || shaped.change.within.added.nonEmpty
    val statement = if (adds) clauses.withSchemaEvolution() else clauses

    // The one commit of a `MERGE` holds the transaction of the batch (`DeltaMergeContractSpec`),
    // and says the state of its sequence as the commit of a writer does (ADR-0037 §1).
    val says = saidBy(batch, shaped, Way.ByMerge(how)).text
    readBack(table, batch, says)
    val settings = Seq(
      TransactionApp -> batch.id.app.value,
      TransactionVersion -> batch.id.seq.value.toString,
      SaidByCommits -> says
    )
    inTheSession(session, settings, s"${batch.id} is merged in") {
      // What the session set, and not Delta's default, which `getOption` gives where nothing is.
      val copies = session.conf.getAll.get(Merge.Copies)
      try {
        if (how.fixed) session.conf.set(Merge.Copies, Merge.NoCopy)
        statement.execute(): Unit
      } finally
        if (how.fixed)
          copies.fold(session.conf.unset(Merge.Copies))(session.conf.set(Merge.Copies, _))
    }
  }
}

object BatchWrite {

  private val log = LoggerFactory.getLogger(classOf[BatchWrite])

  /** What the name of a property of a table of Delta starts with. */
  val TableProperty = "delta."

  /**
   * A write in place of every row of its table, whatever the session says of overwrites, as the
   * engine tells a write whether to merge its schema (ADR-0028 §12). An overwrite that does not
   * say its mode takes the one of `spark.sql.sources.partitionOverwriteMode`, which a profile or
   * `spark-defaults.conf` may set; dynamic, Delta takes the place only of the partitions that the
   * rows are of, and leaves the rows of every other as they were, and refuses an overwrite that
   * gives the table the schema of its rows (`DeltaReplaceWhereContractSpec`). An overwrite of the
   * rows of a source says what it takes the place of by its condition (`replaceWhere`), which
   * Delta holds to whatever the session says.
   */
  def inPlaceOfEveryRow(writer: DataFrameWriter[Row]): DataFrameWriter[Row] =
    writer.mode("overwrite").option(OverwriteMode, "static")

  /** The option of a write that says how an overwrite takes the place of the partitions. */
  private val OverwriteMode = "partitionOverwriteMode"

  /**
   * The batch that a write is of.
   *
   * @param run the attempt that writes it, which need not be the run that planned it
   * @param state the state of its sequence once it is committed, which the commit that holds its
   *   transaction says (ADR-0037 §1): for a batch written to the table of its sequence. None, for
   *   what a batch writes to a quarantine or a staging, which say no state
   */
  final case class Batch(
      run: RunId,
      source: SourceId,
      id: BatchId,
      state: Option[CommitMetadata.State] = None
  )

  /**
   * How rows are merged into those that a table has of their source.
   *
   * @param keys the columns that, with the source, say which row of the table a row given is of
   * @param after whether a row given takes the place of the row that the table has of its key:
   *   for a change, whether it is after it. A condition on the two, which names a column of the
   *   row of the table under `Merge.Table` and one of the row given under `Merge.Given`. A row
   *   given whose key the table does not have is added, whatever this says
   * @param fixed whether the rows given are a copy that the run keeps of them, the same at each
   *   read, and nothing else to make. A `MERGE` reads what it is given twice, once to find the
   *   files that it changes and once to write them, and Delta copies it first, to the local disks
   *   of the executors, wherever it reads anything but tables of Delta: rows that are fixed are
   *   merged with no such copy (`Merge.Copies`)
   * @param unlessTheSame where given, a row given takes the place of the row of its key only
   *   where it is after it and its values are not those of the row (`SameValues`, P12.0)
   */
  final case class Merge(
      keys: Seq[String],
      after: Column,
      fixed: Boolean = false,
      unlessTheSame: Option[Merge.Same] = None
  ) {
    require(keys.nonEmpty, "rows are merged by a key")
  }

  object Merge {

    /** What the condition of a merge names a row of the table by. */
    val Table = "t"

    /** And a row of those given. */
    val Given = "s"

    /**
     * Whether a row of the table is the row of the key of a row given: of the source of the
     * batch, as a literal, and of its key. It is the condition of the merge, and of whatever
     * counts the rows given against the rows of the table as the merge reads them.
     *
     * @param keys the columns of the key, as both have them
     */
    def sameKey(source: SourceId, keys: Seq[String]): Column = {
      def named(of: String, name: String): Column = col(s"$of.`${name.replace("`", "``")}`")
      keys.foldLeft(named(Table, EngineColumns.SourceId) === lit(source.value)) {
        (condition, key) => condition && named(Table, key) === named(Given, key)
      }
    }

    /**
     * The setting of a session that says whether Delta copies what a `MERGE` is given before it
     * reads it: `auto`, unless it is set, copies all but what reads tables of Delta alone, by
     * steps that are deterministic and with no function of a user (`DeltaMergeContractSpec`).
     */
    private[engine] val Copies = "spark.databricks.delta.merge.materializeSource"

    /** What it says for rows that are fixed: no copy. */
    private[engine] val NoCopy = "none"

    /**
     * What a row given is compared with the row of its key by: every column of the rows given,
     * but the keys, the source, and these.
     *
     * @param apartFrom the columns that say what the writer of a row did, and not what it is
     */
    final case class Same(apartFrom: Set[String])
  }

  /**
   * The settings of a session that name the transaction of a `MERGE` of it, and the one that
   * says what its commits say of themselves, which a profile may not set
   * (`Profile.EngineSpark`).
   */
  private val TransactionApp = Profile.EngineSpark.MergeTransactionApp
  private val TransactionVersion = Profile.EngineSpark.MergeTransactionVersion
  private val SaidByCommits = Profile.EngineSpark.CommitUserMetadata

  /**
   * The setting of a session that says whether a text of SQL is read as it is written, a
   * backslash in it a character as any other, and no quote within it: off, unless a profile
   * sets it.
   */
  private val TextsAsWritten = "spark.sql.parser.escapedStringLiterals"

  /** How the rows of a write come to be in its table. */
  sealed private trait Way {

    /**
     * What the commit of the rows is held to (ADR-0032), as this way has Delta count them: what
     * the writer expects, unless the way says otherwise.
     */
    def counted(expected: CommitContext.Expected): CommitContext.Expected = expected

    /** What a table that this way makes is partitioned by. */
    def partitionedBy: Seq[String] = Nil
  }

  private object Way {

    /** By a writer of rows. */
    sealed trait ByWriter extends Way {

      /** The write, told how: before anything else of it is said. */
      def of(writer: DataFrameWriter[Row], source: SourceId): DataFrameWriter[Row]
    }

    /** By a `MERGE` into the rows that the table has of the source. */
    final case class ByMerge(how: Merge) extends Way

    /** After the rows that the table has. */
    case object Append extends ByWriter {
      override def of(writer: DataFrameWriter[Row], source: SourceId): DataFrameWriter[Row] =
        writer.mode("append")
    }

    /**
     * In place of the rows that the table has of the source, by the column of the engine that
     * says the source of a row. The id of a source is written as it is: its grammar has nothing
     * that ends a text of SQL (`SourceId`).
     *
     * @param partitionBy what a table that this write makes is partitioned by
     */
    final case class InPlaceOfItsSource(partitionBy: Seq[String]) extends ByWriter {
      override def partitionedBy: Seq[String] = partitionBy

      override def of(writer: DataFrameWriter[Row], source: SourceId): DataFrameWriter[Row] =
        writer
          .mode("overwrite")
          .partitionBy(partitionBy: _*)
          .option("replaceWhere", s"${EngineColumns.SourceId} = '${source.value}'")

      // Its commit says no count of the rows that it wrote where it adds no file, as one of no
      // row: it wrote none. And it counts as rows that it wrote those of other sources that it
      // copies, from a file with one of its own, which it says apart
      // (`DeltaCommitMetricsContractSpec`): they are not of the batch.
      override def counted(expected: CommitContext.Expected): CommitContext.Expected =
        expected.inTheFilesAdded.less(DeltaTableTransactions.RowsCopied)
    }

    /** In place of all that the table has, with the schema of the rows. */
    case object InPlaceOfAll extends ByWriter {
      override def of(writer: DataFrameWriter[Row], source: SourceId): DataFrameWriter[Row] =
        inPlaceOfEveryRow(writer).option("overwriteSchema", "true")
    }

    /**
     * In place of every row of the table, which the source alone writes.
     *
     * @param partitionBy what the table is partitioned by
     * @param refusal what the write is refused with where the table has a row of another source
     */
    final case class Whole(partitionBy: Seq[String], refusal: String) extends ByWriter {
      override def partitionedBy: Seq[String] = partitionBy

      override def of(writer: DataFrameWriter[Row], source: SourceId): DataFrameWriter[Row] =
        inPlaceOfEveryRow(writer).partitionBy(partitionBy: _*)
    }
  }

  /** How a batch came to be in a table. */
  sealed trait Result

  /**
   * This write committed the batch.
   *
   * @param version the version of the table at which its rows are
   * @param conflicts how many times the write was made again because the table had changed
   * @param rows how many rows the commit says that the write put in the table; none, if the
   *   commit does not say (`DeltaTableTransactions.commit`)
   * @param change what the rows of the attempt that committed changed of the table
   * @param typeWideningTurnedOn whether this write turned type widening on for the table, in a
   *   commit of its own before that of its rows, which changes the protocol of the table
   * @param changeDataTurnedOn whether this write turned change data on for a table that was
   *   there, in a commit of its own before that of its rows, which changes its protocol too
   * @param repartitioned the partitioning that this write, an overwrite of the whole table, gave
   *   the table in place of the one it had, in a commit of its own before that of its rows that
   *   wrote every row again; none, where it gave it none
   */
  final case class Written(
      version: Long,
      conflicts: Int,
      rows: Option[Long],
      change: SchemaChange = SchemaChange.Unchanged,
      typeWideningTurnedOn: Boolean = false,
      changeDataTurnedOn: Boolean = false,
      repartitioned: Option[Repartitioned] = None
  ) extends Result

  /**
   * A table given another partitioning, by the columns of each, in their order.
   *
   * @param from what it was partitioned by
   * @param to what it is partitioned by
   */
  final case class Repartitioned(from: Seq[String], to: Seq[String])

  /**
   * This write committed the batch, by a merge.
   *
   * @param version the version of the table at which the batch is
   * @param conflicts how many times the write was made again because the table had changed
   * @param rows how many rows the commit says that the merge added to the table or changed in
   *   it: not those given, of which one that is not after the row of its key, or that has its
   *   values already where the merge is `unlessTheSame`, changes nothing; none, if the commit
   *   does not say
   * @param change what the rows of the attempt that committed changed of the table
   * @param rowsGiven how many rows the commit says that the merge was given: those of the shape,
   *   and with them any that the shape read from the table itself; none, if the commit does not
   *   say
   * @param notAfter how many of the rows given are not after the row that the table had of their
   *   key, as the shape of the attempt that committed counted them (`Shaped.notAfter`); none,
   *   where it counted none, and where the table may have changed between its count and its
   *   commit (`stillSo`): it is then not known
   */
  final case class Merged(
      version: Long,
      conflicts: Int,
      rows: Option[Long],
      change: SchemaChange = SchemaChange.Unchanged,
      rowsGiven: Option[Long] = None,
      notAfter: Option[NotAfter] = None
  ) extends Result

  /**
   * The rows given to a merge that are not after the row that the table has of their key
   * (`Merge.after`), which the merge is given and does not apply: counted before it, by whoever
   * shaped them, in a read of the table at the version that they were shaped against.
   *
   * @param rows how many
   * @param filesRead how many files of the table the count read: none, where what Delta keeps
   *   of the values of each file said that no file could hold such a row, and nothing was read
   * @param asOfVersion the version of the table that they were counted against
   */
  final case class NotAfter(rows: Long, filesRead: Int, asOfVersion: Long) {

    /** What the commit of the merge says of them. */
    def late: CommitMetadata.Late = CommitMetadata.Late(rows, asOfVersion)
  }

  /**
   * Whether what was counted of the rows given to a merge before it, of the table at the version
   * that they were shaped against (`Shaped.notAfter`), is still true of the table that the merge
   * was committed to. Where it may not be, it is said why, and how many of them came late is not
   * known.
   *
   * It is asked by the run that wrote the batch, of what it counted, and by one that finds the
   * batch written, of what its commit says that was counted (`BatchCommit.late`): the two
   * record the same of one commit, for as long as the log keeps the commits that it is asked of.
   *
   * The count is a read of its own, before the transaction of the merge, and no other writer
   * writes the rows of the source of a batch, under its lease: a compaction writes them again as
   * they were, and another source writes its own. A writer that is none of the engine's may,
   * between the version of the count and that of the commit, as a `DELETE` by hand does. Where
   * the commit is not the next version, each commit between the two is asked, in the log, whether
   * it may have changed such a row (`DeltaTableTransactions.changedBetween`); where one may,
   * what was counted is not known to be of the table that the merge read. The merge itself reads
   * the rows in its transaction, and is as right as ever: it is what is said of it that is not
   * known.
   *
   * Nor is a count known that is more than the rows that the commit says it was given and did
   * not add or change: each row that is not after the row of its key is one of those.
   *
   * @param commit the commit of the batch
   */
  def stillSo(
      tables: DeltaTableTransactions,
      table: TableLocation,
      batch: BatchId,
      source: SourceId,
      late: CommitMetadata.Late,
      commit: BatchCommit
  ): Boolean = {
    val changed = tables.changedBetween(table, batch.app, late.asOfVersion, commit.version)
    val notApplied = for (all <- commit.rowsGiven; in <- commit.rows) yield all - in
    changed.foreach { version =>
      log.warn(
        s"the table at ${table.uri} was changed at its version $version by a commit that may " +
          s"have changed the rows of $source: one that changes rows, and is of no other " +
          s"source, or that the log no longer keeps. It is between the version " +
          s"${late.asOfVersion}, at which the rows of $batch that are not after the row of " +
          s"their key were counted, and the version ${commit.version}, of their commit. The " +
          "batch is written as the table was when its merge read it; how many of its rows " +
          "came late is recorded as not known"
      )
    }
    val more = notApplied.filter(late.rows > _)
    if (changed.isEmpty)
      more.foreach { rows =>
        log.warn(
          s"${late.rows} rows of $batch were counted as not after the row that the table at " +
            s"${table.uri} had of their key at its version ${late.asOfVersion}, and its commit " +
            s"at version ${commit.version} says that $rows of the rows that it was given " +
            "changed nothing: how many of its rows came late is recorded as not known"
        )
      }
    changed.isEmpty && more.isEmpty
  }

  /**
   * The rows of an attempt of a write, as they are to be in the table.
   *
   * @param rows computed by the write
   * @param change what they change of the table, which the commit records: the write merges into
   *   the schema of the table only where it changes it
   * @param sourceClock the moment of the source that the rows are true of, where they are of
   *   one, which the commit records with them (`CommitMetadata.sourceClock`)
   * @param plan the fingerprint of the plan that the rows were made of, where the commit is to
   *   say it: that of the staging of a batch (`CommitMetadata.plan`)
   * @param notAfter how many of the rows are not after the row that the table has of their key,
   *   at the version that they were shaped against, where the shape of a merge counted them
   * @param statistics the columns that the source of the rows wants the table to keep
   *   statistics of, by their names in the table (`StatisticsColumns`): the table is made saying
   *   those that the rows have, and one that is there is told the ones that it has and does not
   *   say. None, and the table is left as it is: what is no table of a source
   */
  /**
   * What the commit of the rows of a write is held to: a count of its operation (ADR-0032), which
   * the LogStore reads in the commit and refuses the commit for where it is not as expected; the
   * state of the sequence of the batch (ADR-0037 §1), which the LogStore looks for in what the
   * commit says of itself, and refuses the commit for where it is not there; and what a test
   * does to the rows that the write is given, after they were counted (`FaultHooks.given`).
   *
   * The state is given here by the run, apart from the batch that the write says in its commit
   * (`Batch.state`): the commit is held to it as Delta wrote the commit, whatever the write
   * told Delta to say, and by whatever way of writing. A write that is held to one and says none
   * in its commit, or another, writes nothing.
   *
   * @param state what the commit that holds the transaction of the batch is to say of its
   *   sequence; none, where the commit of the write is held to none: what is no table of the
   *   rows of a sequence, as a quarantine
   */
  final case class Held(
      expected: Option[CommitContext.Expected],
      given: DataFrame => DataFrame = identity,
      state: Option[CommitMetadata.State] = None
  )

  object Held {

    /** A write held to no count: what is not a batch of a sequence, or no count of it is known. */
    val Nothing: Held = Held(None)
  }

  final case class Shaped(
      rows: DataFrame,
      change: SchemaChange = SchemaChange.Unchanged,
      sourceClock: Option[Instant] = None,
      plan: Option[String] = None,
      notAfter: Option[NotAfter] = None,
      statistics: Seq[String] = Nil,
      noStatistics: Seq[String] = Nil
  )

  /**
   * This write committed the batch, by the merge of a reconciliation (ADR-0028 §8).
   *
   * @param version the version of the table at which the batch is
   * @param conflicts how many times the write was made again because the table had changed
   * @param rows how many rows the commit says that the merge changed: those that it marked,
   *   and those that it brought back; none, if the commit does not say
   */
  final case class Reconciled(version: Long, conflicts: Int, rows: Option[Long]) extends Result

  /**
   * The table was at this batch of its sequence already, or beyond it, and nothing was written.
   *
   * @param version where the batch is; none, if no commit that the log of the table keeps
   *   holds it
   */
  final case class AlreadyThere(version: Option[Long]) extends Result

  /**
   * What a write found of a property of its table that it needs on, type widening or change
   * data, or did to it.
   */
  sealed private trait Turning

  private object Turning {

    /**
     * Nothing is done: the table has it on, or is left as it is, as an operator set it or with a
     * column that it would take the name of.
     */
    case object AsItIs extends Turning

    /** This write turned it on, in a commit of its own. */
    case object TurnedOn extends Turning

    /** Turning it on lost to a change of the table by another writer. */
    final case class Lost(conflict: Throwable) extends Turning
  }

  /**
   * What a write turned on for its table, or changed of it, in commits of their own before that
   * of its rows.
   */
  final private case class Turned(
      typeWidening: Boolean,
      changeData: Boolean,
      repartitioned: Option[Repartitioned]
  )

  private object Turned {
    val Nothing: Turned = Turned(typeWidening = false, changeData = false, repartitioned = None)
  }

  /**
   * What the message of the refusal that an overwrite of the whole table raises starts with
   * (`raise_error`): the failure is then that refusal, with what it says after this.
   */
  private val Raised = "lakehouse-ingestion, an overwrite of the whole table: "

  /** Spark's condition for an error that a query raised itself. */
  private val UserRaised = "USER_RAISED_EXCEPTION"

  /** The refusal that an overwrite of the whole table raised, in whatever Spark wrapped it. */
  private def raisedBy(failure: Throwable): Option[String] =
    Iterator
      .iterate(failure)(_.getCause)
      .takeWhile(_ != null)
      .take(MaxCauses)
      .collectFirst {
        case spark: SparkThrowable if spark.getCondition == UserRaised =>
          Option(spark.getMessageParameters).flatMap(p => Option(p.get("errorMessage")))
      }
      .flatten
      .filter(_.startsWith(Raised))
      .map(_.stripPrefix(Raised))

  /**
   * Whether the LogStore refused a commit of a write for its base (ADR-0026), in whatever Delta
   * or Spark wrapped it.
   */
  private def changedSinceBase(failure: Throwable): Boolean =
    Iterator
      .iterate(failure)(_.getCause)
      .takeWhile(_ != null)
      .take(MaxCauses)
      .exists(_.isInstanceOf[TableChangedSinceBaseException])

  /** How far the causes of a failure are followed: further than any chain that ends. */
  private val MaxCauses = 64

  /**
   * Whether Delta refused a write for a column under a name that change data takes, in whatever
   * Spark wrapped it: to turn change data on for a table that has one, or to write one to a table
   * that keeps it (`TableShape.ChangeDataColumns`). Delta says it of the table as its own
   * transaction read it, before the commit.
   */
  private def changeDataColumnRefused(failure: Throwable): Boolean =
    Iterator
      .iterate(failure)(_.getCause)
      .takeWhile(_ != null)
      .take(MaxCauses)
      .exists {
        case delta: SparkThrowable => ChangeDataColumnRefusals.contains(delta.getCondition)
        case _ => false
      }

  /** The conditions of the refusals of Delta that `changeDataColumnRefused` looks for. */
  private val ChangeDataColumnRefusals =
    Set("DELTA_TABLE_ALREADY_CONTAINS_CDC_COLUMNS", "RESERVED_CDC_COLUMNS_ON_WRITE")

  /**
   * How many times a write is made again, within itself, on a table whose schema or protocol
   * changed under it. Once is what two sources that make one table at the same moment need
   * (ADR-0010 §1). One other writer may still change the table twice in a row: the first
   * widening that it makes is two commits that change the metadata, the `ALTER` that turns type
   * widening on and the commit of its rows (ADR-0026 §6), and a write shaped before both may lose
   * to each, one after the other. The second refusal leaves the write as a conflict, which the
   * classifier has the run try again within its budget (ADR-0022), and which ends the run in 3
   * once the budget runs out (ADR-0026 §5).
   */
  val Retries = 1

  private def firstLine(message: String): String =
    Option(message)
      .flatMap(_.linesIterator.map(_.trim).find(_.nonEmpty))
      .fold("no message")(Text.printable)
}
