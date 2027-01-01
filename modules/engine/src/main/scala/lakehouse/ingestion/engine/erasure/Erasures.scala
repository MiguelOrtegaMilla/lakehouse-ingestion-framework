package lakehouse.ingestion.engine.erasure

import java.time.Instant
import java.util.Locale

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{
  ConfigVersion,
  Durations,
  EngineColumns,
  PathTableLocator,
  Profile,
  RelativePath,
  RootUri,
  Source,
  TableLocation
}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.{
  Application,
  ConfigSnapshots,
  ControlDatabase,
  DisabledSource,
  LeasedRun,
  LeaseLostException,
  SavedStates,
  SourceStates,
  WriterLeases
}
import lakehouse.ingestion.engine.delta.{
  BatchWrite,
  CommitMetadata,
  DeltaTableTransactions,
  KernelSequenceStates,
  Lake,
  SequenceStates,
  StateSaver
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.silver.{
  BronzeRanges,
  ExactText,
  MaskKey,
  SilverChanges,
  SilverCursor,
  SilverSchema,
  SilverStaging
}
import lakehouse.ingestion.engine.{
  EpochAnnouncement,
  ErasurePoint,
  Failures,
  FaultHooks,
  LogContext,
  RunEnded,
  RunJobs,
  RunRetries
}
import lakehouse.ingestion.logstore.{CommitContext, EpochNotInForceException}
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import org.apache.spark.sql.functions.{col, from_json, lit}
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession}
import org.slf4j.LoggerFactory

/**
 * The erasure of a person from the tables of a source (ADR-0035): the rows of the keys that an
 * operator gives, deleted from its table of Silver, from its table of Bronze, and from what
 * Silver set apart of its rows, with the staging of the source swept after them.
 *
 * '''A run of its own''', of the kind `erase`, an action of an operator (ADR-0021): it says who
 * asked for it and why. It is a run of the source, by its row of Bronze, and the lease of its
 * row is that of the regular sequence of the source there.
 *
 * '''It holds every lease that a writer of its tables writes under''', before it deletes
 * anything:
 *
 *  - with its own, or not at all, those of the compaction of each table that it deletes from
 *    (`LeasedRun.open`): where a compaction, a vacuum, an expiry or another erasure has one of
 *    them, it is recorded as skipped, and has taken nothing;
 *  - then those of every other sequence of its source, of Silver and of its backfills, and of
 *    the sequences of the other sources that write one of its tables: marked, and taken as each
 *    comes free, as the last attempt of a compaction takes those of its writers (ADR-0033 §1),
 *    within the time that a compaction waits for them. One that does not come to hold them all
 *    fails, having deleted nothing, and gives up what it held.
 *
 * Every epoch is announced before a table is asked anything under it, and every commit of the
 * run is held to them all by the LogStore (ADR-0019, ADR-0033 §3): an erasure that lost one of
 * its leases deletes nothing more.
 *
 * '''No row that it deletes is to come back behind it''', which is what it asks first, with
 * those leases in its hands, so that what it finds stays so while it deletes:
 *
 *  - no batch of a sequence of its source is planned and not committed. Such a batch may have
 *    read the rows, or keep them in the staging, and the run that finishes it would write them;
 *  - the sequence of Silver has every row that Bronze has of the source, and its rows are
 *    masked with the key that the run has. A sequence that is behind reads the versions of
 *    Bronze that it has not read by the files that they had, in which a row that is deleted
 *    from Bronze still is.
 *
 * Where either is not so it fails, deletes nothing, and says what to run for it to be so.
 *
 * '''The keys are rows, and never text''': what an operator gives is compared with the rows of
 * a table as rows that a `MERGE` is given, so that no commit says a key
 * (`DeltaErasureContractSpec`), and it is in no message, no line of a log and no row of the
 * control plane, which has how many they were. A value of a key is read as the column of
 * Bronze has it, and a row of Bronze is that of a key where its value is that one, or is the
 * same once Silver has typed both: two texts that Silver reads as one number are one key
 * there. A row of Silver is that of a key as `reconcile-deletes` tells it: typed, and masked
 * where the key is.
 *
 * '''Each table, in a commit that says its run''' (`CommitMetadata.deletion`), where the table
 * has a row of a key; then the files in which a deletion vector hides a row are written again
 * without it (`REORG … APPLY (PURGE)`), and a checkpoint of the table is written, so that the
 * commits before it go from its log together once they are old enough, and not when some later
 * checkpoint happens to be written (`DeltaErasureContractSpec`). Silver first, so that what
 * fails the run halfway leaves in Silver nothing that Bronze has not.
 *
 * '''Before the checkpoint of a table, the states of the sequences that write it are saved in
 * it''' (`StateSaver`, ADR-0037 §2), as a vacuum saves them before its own: a checkpoint is
 * when Delta lets go of the commits that are old enough, and the commit of a batch is what
 * says the state of its sequence. An erasure that cannot save ends there, as with any failure
 * of it, and writes no checkpoint of that table. What Silver set apart has the state of no
 * sequence, and nothing is saved there.
 *
 * '''What is deleted is then in the files that each table had''', and the least and greatest
 * values of its key in the log of each, until a vacuum of the table that comes after the time
 * that the table keeps them for. What the run says is by when, for each table. The records
 * that Bronze rejected of the source are text that was not read as a row, which nothing looks
 * into by a key: they go by their age (`expire-quarantine`).
 *
 * '''A run that ended without saying what it did is said by the next''' that deletes from the
 * same table, an erasure or an expiry, as `Expirations` says it.
 *
 * @param lake the root of the lake of the profile
 * @param retries for how long an erasure tries again after a failure that may pass, and how
 *   far apart (ADR-0022 §5): those of the profile
 * @param leaseWait for how long it waits for the leases of the sequences that write its tables:
 *   that of a compaction (`compaction.lease_wait`)
 * @param hooks what an erasure does at its fault points (`ErasurePoint`): nothing, but in tests
 * @param statesOf what reads and says the state that a table has saved of a sequence: that of
 *   Delta Kernel, but in a test of an erasure that cannot save
 */
final class Erasures(
    database: ControlDatabase,
    spark: SparkSession,
    lake: RootUri,
    timing: LeaseTiming,
    retries: Profile.Retries,
    leaseWait: FiniteDuration,
    hooks: FaultHooks = FaultHooks.Off,
    statesOf: (SparkSession, DeltaTableTransactions) => SequenceStates =
      new KernelSequenceStates(_, _)
) {
  import Erasures._

  private val locator = new PathTableLocator(lake)
  // The configuration that Delta hands the LogStore: where its coordination store is.
  private val hadoop = spark.sessionState.newHadoopConf()
  private val tables = new DeltaTableTransactions(spark)
  private val confinement = new Lake(lake, hadoop)
  private val ranges = new BronzeRanges(spark)
  // What saves the state of the sequences of a table before the erasure writes its checkpoint.
  private val saver = new StateSaver(database, tables, statesOf(spark, tables))

  /**
   * Deletes the rows of `keys` from the tables of `source`.
   *
   * @param config the configuration that the run is recorded with
   * @param sharing the sources of the configuration: those among them that write one of the
   *   tables of `source` are kept from it while the run deletes
   * @param maskKey the key that a run of `source` into Silver is given to mask with, or none, as
   *   that run is given it (`MaskKey.of`): the run is held to the one that masked the rows that
   *   Silver has, as that run is
   * @param stopAsked whether whoever started the run has asked it to stop: it stops while it
   *   waits for its leases, and goes on once it deletes
   */
  def erase(
      source: Source,
      config: ConfigVersion,
      request: OperatorRequest,
      keys: Keys,
      sharing: Seq[Source],
      maskKey: Option[MaskKey],
      stopAsked: () => Boolean = () => false
  ): Outcome = {
    val id = RunId.generate()
    targetsOf(source) match {
      // Before anything is opened: there is no lease to ask for, and no run to record.
      case Left(refused) =>
        log.error(s"nothing of ${source.id} was looked at: ${refused.getMessage}")
        Outcome.Failed(id, refused.failure, refused.getMessage)
      case Right(targets) =>
        val start = RunStart(
          id,
          source.id,
          Layer.Bronze,
          RunKind.Erase,
          Application.instance,
          Application.version,
          config.hash,
          Some(request),
          erases = Some(Erasure(keys.size, source.quarantine.retention.toMillis))
        )
        LogContext.ofRun(start, spark.sparkContext)(
          held(start, config, source, targets, keys, sharing, maskKey, stopAsked)
        )
    }
  }

  /**
   * What an erasure of `keys` would delete now, with nothing deleted: how many rows of them
   * each table of the source has, as it stands. It is no run, and holds no lease: what it
   * counts is what an erasure that came this moment would find, and what an erasure asks under
   * its leases, of a batch that is planned and of a Silver that is behind, it does not ask.
   *
   * @throws RunFailedException what an erasure is refused for with no lease asked: a
   *   configuration that what was ingested cannot follow, another key of the masks than the
   *   one that Silver was written with, a key that is no value of its column or is not written
   *   exactly as one
   */
  def wouldErase(
      source: Source,
      config: ConfigVersion,
      keys: Keys,
      maskKey: Option[MaskKey]
  ): Would = {
    val nothing = "Nothing was deleted"
    val targets = targetsOf(source).fold(refused => throw refused, identity)
    // As an erasure is refused: by the state that the sequence of Silver has now, with no
    // lease of it.
    val silver = database.run(SourceStates.find(_, source.id, Layer.Silver)).flatMap(_.watermark)
    changed(source, config, silver).foreach { why =>
      throw RunFailedException.permanent(s"$why. $nothing")
    }
    // And by the key of the masks, which an erasure is refused for as well: with another the
    // keys are those of no row of Silver, and what is counted there would be none, said as if
    // the person had none.
    for {
      _ <- targets.find(_.what == What.Silver)
      state <- silver
      why <- maskedWithAnother(source, cursorOf(source, state), maskKey, "this dry run")
    } throw RunFailedException.permanent(s"$why. $nothing")
    val there = targets.filter(target => tables.standing(target.table).nonEmpty)
    val shapes = Shapes.of(source, there, tables, maskKey, nothing)
    val session = spark.newSession()
    val read = shapes.read(keys, session)
    notKeys(source, keys, read, nothing).foreach(why => throw RunFailedException.permanent(why))
    Would(
      keys.size,
      there.map { target =>
        confinement.confine(target.table)
        val matching = shapes.of(target, keys.in(session))
        val rows = session.read
          .format("delta")
          .load(target.table.uri)
          .as(Of.Table)
          .join(matching.keys.as(Of.Keys), matching.condition, "left_semi")
          .count()
        (target.name, target.what, rows)
      },
      read.notOfSilver
    )
  }

  /**
   * Why the rows of the tables are not told by the configuration that the run has: it changed,
   * since the state of a layer was last advanced, in a way that what the layer has of the
   * source cannot follow (ADR-0007, ADR-0028 §13), which a run of the source is refused for;
   * or it names no table of Silver, and the sequence of Silver of the source has a state. A
   * key is read, typed and masked as the configuration says, in the tables that it names:
   * with another, the keys are those of no row, or the tables are others, and the run would
   * end well with the rows of the person where they were.
   */
  private def changed(
      source: Source,
      config: ConfigVersion,
      silver: Option[io.circe.Json]
  ): Option[String] = {
    val broken = Seq(Layer.Bronze, Layer.Silver).flatMap { layer =>
      database.run(ConfigSnapshots.ofState(_, source.id, layer)).toSeq.flatMap { last =>
        ConfigVersion
          .breakingChanges(last.content, config)
          .filter(SourceLayer.cannotFollow(_, layer))
          .map(change => (layer, last.hash, change.message))
      }
    }
    if (broken.nonEmpty) {
      val ofSilver = broken.exists(_._1 == Layer.Silver)
      Some(
        s"the configuration of ${source.id} changed in a way that what was ingested of it " +
          s"cannot follow: ${broken.map(_._3).distinct.mkString("; ")}. A key is read, typed " +
          "and masked as the configuration says, in the tables that it names: the keys of " +
          "the erasure would be those of no row that was written under the one before. The " +
          "configuration that the state of the source was last advanced with is in " +
          "control.config_snapshot, under the hash " +
          s"${broken.map(_._2).distinct.mkString(" (Bronze) and ")}: give the erasure that " +
          "one" +
          (if (ofSilver)
             "; or, for what Silver cannot follow, reset its sequence (reset-state --source " +
               s"${source.id} --layer silver) and run the source, which writes its rows " +
               "again as the configuration says them now"
           else "")
      )
    } else if (silver.nonEmpty && source.targets.silver.isEmpty)
      Some(
        s"the sequence of Silver of ${source.id} has a state, and its configuration names no " +
          "table of Silver (targets.silver): the rows that its runs wrote there, what they " +
          "set apart and their staging would be left as they are. Give the erasure the " +
          "configuration that names the table"
      )
    else None
  }

  /** Where the sequence of Silver of a source is, as its state says it. */
  private def cursorOf(source: Source, state: io.circe.Json): SilverCursor =
    SilverCursor
      .of(state)
      .fold(
        reason => throw new IllegalStateException(s"the state of ${source.id} in Silver $reason"),
        identity
      )

  /**
   * Why the keys of an erasure are those of no row of Silver: its rows are masked with another
   * key than the one that was given, or one of the two has none. As a run of the source into
   * Silver is held to it: by the fingerprint of the key, and by none where it has none.
   *
   * It is asked by an erasure, which deletes nothing then, and by its dry run, which would
   * count no row of a key and say so as if the person had none there.
   *
   * @param by who was given the key: "this run", or what a dry run is
   */
  private def maskedWithAnother(
      source: Source,
      cursor: SilverCursor,
      mine: Option[MaskKey],
      by: String
  ): Option[String] =
    Option.when(cursor.hmacKey != mine.map(_.fingerprint))(
      s"the rows of ${source.id} in Silver are masked with another key than the " +
        s"one that $by has, or one of the two has none (masks.hmac_key), by " +
        "their fingerprints: a key " +
        "of the erasure, masked with this one, is that of no row there. Give " +
        "it the key that masked them; or reset the sequence " +
        s"(reset-state --source ${source.id} --layer silver) and run the " +
        "source, which writes its rows again under the key that there is"
    )

  /**
   * Why the run deletes nothing for the keys that it was given: one of them is no value of a
   * column of the key, as the table of Bronze has it, or is not written exactly as one.
   *
   * '''No value''': it is the key of no row, in any table, and a run that left it out would say
   * that the person has no row: a date in another notation, the values of a key in another
   * order, a token where the value goes.
   *
   * '''Not written exactly''' (`ExactText`): a cast reads it as another value than the one that
   * it says, a decimal rounded to the digits that the column keeps or a year alone as its
   * first day, and that value is the key of another row. A run that went on would delete the
   * rows of somebody else, and say that it deleted those of the person.
   *
   * A key is said by where it was given (`Keys.said`), and never by a value of it.
   */
  private def notKeys(source: Source, keys: Keys, read: Read, nothing: String): Option[String] = {
    def others(more: Int): String =
      if (more == 1) ", and neither is 1 more of its column"
      else if (more > 1) s", and neither are $more more of theirs"
      else ""
    val asGiven = "A key is given as the source " +
      "has it, with a value for each column of the key in the order of the configuration " +
      s"(${source.keys.map(_.value).mkString(", ")})"
    read.noValues.headOption
      .map { case (place, column) =>
        s"${keys.said(place)} is no value of the column $column, as the table of Bronze of " +
          s"${source.id} has it" + others(read.noValues.size - 1) +
          s": it is the key of no row. $nothing. $asGiven"
      }
      .orElse(read.notExact.headOption.map { inexact =>
        s"${keys.said(inexact.place)} is not written exactly as a value of the column " +
          s"${inexact.column} (${inexact.kind}), as " +
          (if (inexact.ofSilver) "Silver types it"
           else s"the table of Bronze of ${source.id} has it") +
          others(read.notExact.size - 1) +
          ": read as that type it is another value than the one that it says, which may be " +
          s"the key of another row. $nothing. $asGiven: a number with no more digits than its " +
          "column keeps, a date as yyyy-MM-dd and no more, a moment with its hour and its " +
          "minutes at the least (yyyy-MM-dd HH:mm:ss, with the fraction of its seconds and " +
          "its offset if it has them)"
      })
  }

  /**
   * The tables that an erasure of `source` deletes from, in the order in which it does, each
   * with the lease of its compaction: by the key that the commits of the table are coordinated
   * under (ADR-0011).
   */
  private def targetsOf(source: Source): Either[RunFailedException, Seq[Target]] = {
    def target(name: RelativePath, what: What): Target = {
      val table = locator.locate(name)
      val lease = LeaseKey
        .compaction(confinement.keyOf(table))
        .fold(
          reason =>
            throw RunFailedException.permanent(
              s"the table at ${table.uri} $reason, and an erasure deletes from it under the " +
                "lease of its compaction, by that name. Nothing was deleted"
            ),
          identity
        )
      Target(name, table, lease, what)
    }
    try {
      val bronze = SourceLayer.table(source, Layer.Bronze).map(target(_, What.Bronze))
      val silver = SourceLayer.table(source, Layer.Silver).map(target(_, What.Silver))
      val apart = silver.map(_ => target(Quarantine.table(source.id, Layer.Silver), What.SetApart))
      Right(silver.toSeq ++ bronze ++ apart)
    } catch { case refused: RunFailedException => Left(refused) }
  }

  /**
   * Takes the leases of the run, announces their epochs, and deletes. A failure that may pass
   * has it all done again, after a wait, within the budget of the profile, until the run starts
   * the transaction that ends it (ADR-0022 §4, §5); that transaction is settled when it gives
   * no answer (§6). A failure that nothing knows the class of ends the run as `internal`, with
   * its leases given up (ADR-0022 §3); a fatal error of the JVM is let through, with the leases
   * left to run out.
   */
  private def held(
      start: RunStart,
      config: ConfigVersion,
      source: Source,
      targets: Seq[Target],
      keys: Keys,
      sharing: Seq[Source],
      maskKey: Option[MaskKey],
      stopAsked: () => Boolean
  ): Outcome = {
    val retried = new RunRetries(retries, s"the run ${start.id} of ${start.source}")
    opened(start, config, retried, targets) match {
      case Left(notOpened) => told(None)(notOpened)
      case Right(leased) =>
        told(Some(leased)) {
          val jobs = new RunJobs(spark, start.id)
          leased.onLost { loss =>
            jobs.stop(s"the run ${start.id} lost a lease that it held: ${loss.reason}")
          }
          val attempt =
            new Attempt(
              leased,
              retried,
              source,
              config,
              targets,
              keys,
              sharing,
              maskKey,
              stopAsked
            )
          try
            jobs.during(retried(leased.lost.isEmpty && !leased.ending) {
              val turn = WriterEpoch(start.leaseKey.value, leased.epoch.value)
              // Its own, and those of its tables: before any of them is asked anything, so that
              // a compaction, a vacuum or an expiry that lost its lease to this run commits
              // nothing from here on (ADR-0019).
              val refused = (turn -> false) +: leased.tables.map { table =>
                WriterEpoch(table.key.value, table.epoch.value) -> true
              }
              refused.iterator
                .map { case (epoch, other) =>
                  EpochAnnouncement.announce(hadoop, start, epoch, ofAWriter = other)
                }
                .collectFirst { case Left(reason) => reason } match {
                case Some(reason) => fail(leased, FailureClass.Permanent, reason, attempt.ending)
                case None =>
                  hooks.erasing(ErasurePoint.WithItsLeases, start)
                  attempt.run(turn)
              }
            })
          catch {
            case refused: Throwable if Failures.outOfTurn(refused).nonEmpty =>
              fenced(leased, Failures.outOfTurn(refused).get)
            case gone: LeaseLostException => stopped(leased, gone.loss, attempt, None)
            case NonFatal(failure) if leased.lost.nonEmpty =>
              stopped(leased, leased.lost.get, attempt, Some(failure))
            case failure @ Failures.Known(classed)
                if leased.ending && RunRetries.mayPass(classed.failure) =>
              unsettled(leased, classed, failure)
            case Failures.Known(classed) =>
              fail(leased, classed.failure, classed.getMessage, attempt.ending)
            case NonFatal(unclassified) =>
              log.error(
                s"the run ${start.id} of ${start.source} failed with what nothing classified, a " +
                  "mistake of the application",
                unclassified
              )
              fail(
                leased,
                FailureClass.Internal,
                Failures.unclassified(unclassified),
                attempt.ending
              )
            case fatal: Throwable =>
              leased.close()
              throw fatal
          }
        }
    }
  }

  private def told(leased: Option[LeasedRun])(outcome: Outcome): Outcome = {
    val learned = leased.fold[LeasedRun.Learned](LeasedRun.Learned.NoneMade)(_.learned)
    val said = outcome match {
      case _: Outcome.Skipped => RunEnded.Skipped
      case Outcome.Failed(_, failure, _, _) if leased.isEmpty => RunEnded.unopened(failure)
      case Outcome.Failed(_, failure, _, _) => RunEnded.of(Some(failure), learned)
      case _: Outcome.Done => RunEnded.of(None, learned)
    }
    RunEnded.say(outcome.run, said)
    outcome
  }

  private def opened(
      start: RunStart,
      config: ConfigVersion,
      retried: RunRetries,
      targets: Seq[Target]
  ): Either[Outcome, LeasedRun] =
    try
      retried(may = true)(
        LeasedRun.open(database, start, config, timing, retried, targets.map(_.lease))
      ).left.map { skipped =>
        Outcome.Skipped(
          start.id,
          skipped.busy,
          targets.find(_.lease == skipped.busy).map(_.name),
          skipped.holder,
          skipped.until,
          Option.when(skipped.busy.ofACompaction)(skipped.holderOfTheTable),
          skipped.awaited
        )
      }
    catch {
      case lost: LeaseLostException =>
        val message = s"the run ${start.id} lost the lease of ${lost.lease} before it did " +
          s"anything: ${lost.loss.reason}. The run that holds the lease goes on"
        log.error(message)
        Left(Outcome.Failed(start.id, FailureClass.Transient, message))
      case failure @ Failures.Known(classed) =>
        log.error(
          s"the run ${start.id} of ${start.source} could not take its leases " +
            s"(${classed.failure})",
          failure
        )
        Left(Outcome.Failed(start.id, classed.failure, classed.getMessage))
    }

  final private class Attempt(
      leased: LeasedRun,
      retried: RunRetries,
      source: Source,
      config: ConfigVersion,
      targets: Seq[Target],
      keys: Keys,
      sharing: Seq[Source],
      maskKey: Option[MaskKey],
      stopAsked: () => Boolean
  ) {
    private val start = leased.start

    // The leases of the other sequences that write its tables, once it has asked for them:
    // asked for once, whichever attempt, and held from one attempt to the next.
    private var writers = Option.empty[WriterLeases]
    // Those of them whose epoch the run has announced to the coordination store: a lease that
    // was taken as an attempt failed is held by the next, which is not told of it again.
    private var announced = Set.empty[WriterEpoch]
    // The tables whose log the run has read for the commits of the runs before it that said
    // nothing of what they did there.
    private var saidOfTheOthers = Set.empty[LeaseKey]
    // The versions of its tables that the commits of its attempts found another writer had
    // taken: none, until an attempt asked for a commit.
    private var contention = Option.empty[Long]
    // Whether the run stopped because whoever started it asked it to, while it waited.
    private var askedToStop = false
    // The tables that the run has looked at to delete from them, the first first, each with
    // the version that its commits there are after.
    private var lookedAt = Vector.empty[(Target, Long)]
    // What the run found saved of the states of the sequences of each table, and saved: what
    // an attempt said to a table stays said for the attempts after it.
    private var saved = Map.empty[LeaseKey, Vector[SavedStates.Found]]

    /** What the run counted, as its end says it: its retries, and the versions found taken. */
    def counts: RunCounts =
      retried.into(RunCounts(commitContention = contention.map(Math.toIntExact)))

    /**
     * How a run that failed ends: with no commit said. Those that it may have made are in the
     * log of each table, for the next run that deletes from it.
     */
    def ending(failure: FailureClass, message: String): RunEnd =
      RunEnd.Failed(failure, message, counts)

    def run(turn: WriterEpoch): Outcome = {
      leased.verify()
      sequences() match {
        case Left(why) =>
          fail(leased, FailureClass.Transient, why, ending) match {
            case failed: Outcome.Failed => failed.copy(stopped = askedToStop)
            case other => other
          }
        case Right(theirs) =>
          val epochs = leased.tables.map(one => WriterEpoch(one.key.value, one.epoch.value)) ++
            theirs.map(one => WriterEpoch(one.key.value, one.epoch.value))
          inTheWay() match {
            case Some((failure, why)) => fail(leased, failure, why, ending)
            case None =>
              hooks.erasing(ErasurePoint.BeforeItsDeletes, start)
              val shapes =
                Shapes.of(source, targets, tables, maskKey, s"The run ${start.id} deleted nothing")
              val read = shapes.read(keys, spark.newSession())
              notKeys(source, keys, read, "This run deleted nothing") match {
                case Some(why) => fail(leased, FailureClass.Permanent, why, ending)
                case None =>
                  val erased = targets.flatMap { target =>
                    val did = deleted(target, shapes, turn, epochs)
                    target.what match {
                      case What.Silver => hooks.erasing(ErasurePoint.AfterSilver, start)
                      case What.Bronze => hooks.erasing(ErasurePoint.AfterBronze, start)
                      case What.SetApart => ()
                    }
                    did
                  }
                  val swept =
                    if (targets.exists(_.what == What.Silver)) Some(sweptStaging(turn, epochs))
                    else None
                  hooks.erasing(ErasurePoint.AfterItsDeletes, start)
                  done(erased, swept, read.notOfSilver)
              }
          }
      }
    }

    /**
     * The leases of every other sequence that writes the tables of the run, held: those of its
     * source, of Silver and of its backfills, and those of the sources that write one of its
     * tables with it, of Bronze, of their backfills and of Silver. Marked, each, and taken as
     * it comes free, with its epoch announced, until they are all held or the time that the
     * run waits for them has passed.
     *
     * @return the leases; or why they are not all held, for a run that then deletes nothing
     */
    private def sequences(): Either[String, Seq[WriterLeases.Held]] =
      writers.orElse(asked()) match {
        case None => Right(Nil)
        case Some(asked) =>
          writers = Some(asked)
          awaited(asked).flatMap { held =>
            // With every one of them held, the backfills are asked again: one of a source
            // that writes a table of the run with it may have started before the run held
            // the lease of that source, and after it asked which there were. None starts once
            // it holds that lease (`LeasedRun.open`), so this is found before anything is
            // deleted, or never.
            val since = theirs().filterNot(asked.keys.contains)
            Either.cond(
              since.isEmpty,
              held,
              s"the run ${start.id} holds the leases that it asked for, and " +
                (if (since.size == 1) "a backfill" else s"${since.size} backfills") +
                " that it did not ask for started meanwhile, which may write a table of " +
                s"${source.id} beside it (${since.map(_.value).mkString(", ")}). $soFar: ask " +
                "for the erasure again, with the same keys, and it waits for " +
                (if (since.size == 1) "it" else "them")
            )
          }
      }

    /** The leases to ask for, as the configuration and the control plane say them now. */
    private def asked(): Option[WriterLeases] = {
      val keys = theirs()
      Option.when(keys.nonEmpty) {
        log.info(
          s"the run ${start.id} asks for the leases of the other sequences that write the " +
            s"tables of ${source.id}: ${keys.map(_.value).sorted.mkString(", ")}"
        )
        hooks.erasing(ErasurePoint.BeforeItsMarks, start)
        leased.writers(keys)
      }
    }

    /**
     * The other sequences that write the tables of the run, as the configuration and the
     * control plane say them now, by their leases.
     */
    private def theirs(): Seq[LeaseKey] = {
      def tableOf(of: Source, layer: Layer): Option[String] =
        SourceLayer.table(of, layer).map(name => confinement.keyOf(locator.locate(name)))
      def shares(layer: Layer): Seq[Source] =
        sharing.filter { other =>
          other.id != source.id && tableOf(source, layer).exists(tableOf(other, layer).contains)
        }
      val intoBronze = shares(Layer.Bronze)
      val ofBackfills = leased
        .openBackfills((source +: intoBronze).map(_.id))
        // A backfill writes the table of its layer: those of Bronze, for every source of it.
        .filter(one => one.source == source.id || one.layer == Layer.Bronze)
        .map(_.leaseKey) ++
        // And those that a run is in flight for, which its first run has not created yet.
        leased.backfillsInFlight((source +: intoBronze).map(_.id))
      val all =
        SourceLayer
          .table(source, Layer.Silver)
          .map(_ => LeaseKey.of(source.id, Layer.Silver))
          .toSeq ++
          intoBronze.map(other => LeaseKey.of(other.id, Layer.Bronze)) ++
          shares(Layer.Silver).map(other => LeaseKey.of(other.id, Layer.Silver)) ++
          ofBackfills
      all.distinct.filter(_ != start.leaseKey)
    }

    private def awaited(asked: WriterLeases): Either[String, Seq[WriterLeases.Held]] = {
      val since = System.nanoTime()
      var last = Seq.empty[WriterLeases.Waiting]
      var answer = Option.empty[Either[String, Seq[WriterLeases.Held]]]
      while (answer.isEmpty) {
        leased.verify()
        val progress = asked.ask()
        progress.taken.foreach { one =>
          log.info(
            s"the run ${start.id} holds the lease of ${one.key} under epoch ${one.epoch}" +
              one.tookOver.fold("")(previous =>
                s"; it expired for the run $previous, which ended halfway and is marked ABANDONED"
              )
          )
        }
        // Every lease that it holds and has not announced, and not those alone that this
        // asking took: one that was taken as an attempt failed, before its epoch was
        // announced or as another was asked for, is held from then on and taken no more, and
        // a commit held to an epoch that is not in force is refused. Before a table is asked
        // anything under it: a run of the sequence that lost its lease to this one commits
        // nothing from here on (ADR-0019).
        progress.held
          .map(one => WriterEpoch(one.key.value, one.epoch.value))
          .filterNot(announced)
          .foreach { epoch =>
            hooks.erasing(ErasurePoint.WithAWritersLease, start)
            EpochAnnouncement.announce(hadoop, start, epoch, ofAWriter = true) match {
              case Left(refused) => throw RunFailedException.permanent(refused)
              case Right(()) => announced += epoch
            }
          }
        if (progress.waiting.isEmpty) answer = Some(Right(progress.held))
        else {
          val waited = (System.nanoTime() - since).nanos
          def gaveUp(why: String): String =
            s"the run ${start.id} $why (${asked.keys.mkString(", ")}). It waited for " +
              s"${progress.waiting.map(said).mkString("; ")}. This run deleted nothing: it " +
              "gives up the leases that it held, and an erasure that is asked for again, " +
              "with the same keys, tries again"
          if (stopAsked()) {
            askedToStop = true
            answer = Some(
              Left(
                gaveUp(
                  "was asked to stop while it waited for the leases of the sequences that " +
                    s"write the tables of ${source.id}, and stopped"
                )
              )
            )
          } else if (waited >= leaseWait)
            answer = Some(
              Left(
                gaveUp(
                  "did not come to hold the leases of the sequences that write the tables " +
                    s"of ${source.id} within ${Durations.render(leaseWait)} " +
                    "(compaction.lease_wait)"
                )
              )
            )
          else {
            if (progress.waiting != last)
              log.info(
                s"the run ${start.id} waits for ${progress.waiting.map(said).mkString("; ")}"
              )
            last = progress.waiting
            Thread.sleep(Look.min(leaseWait - waited).toMillis.max(1L))
          }
        }
      }
      answer.get
    }

    private def said(waiting: WriterLeases.Waiting): String = waiting match {
      case WriterLeases.Waiting.ForItsHolder(key, holder) =>
        s"the lease of $key, which the run $holder holds"
      case WriterLeases.Waiting.ForAMark(key, mark) =>
        s"the lease of $key, which the run ${mark.run} waits for"
      case WriterLeases.Waiting.NotMarked(key) =>
        s"the lease of $key, which it has not asked for yet"
    }

    /**
     * What keeps the run from deleting, with every lease in its hands: a batch of its source
     * that is planned, or a sequence of Silver that has not every row that Bronze has of it.
     *
     * @return the class of the failure and what to do; none, where nothing is in the way
     */
    private def inTheWay(): Option[(FailureClass, String)] = {
      val now = leased.sequencesOf(source.id)
      val nothing = soFar
      val again = s"then ask for the erasure again, with the same keys"
      changed(source, config, now.silver)
        .map(why => FailureClass.Permanent -> s"$why. $nothing")
        .orElse(planned(now, nothing, again))
        .orElse(behind(now.silver).map { case (failure, why) =>
          failure -> s"$why; $again. ${DisabledSource.enabledFirst(source.id)}. $nothing"
        })
    }

    private def planned(
        now: LeasedRun.Sequences,
        nothing: String,
        again: String
    ): Option[(FailureClass, String)] =
      now.planned.headOption
        .map { batch =>
          val others = now.planned.size - 1
          // The commands, but for where their profile and their sources are: those of the
          // sequence of the batch.
          val (run, ofItsSequence) = batch.app.backfill match {
            case Some(backfill) =>
              (
                s"backfill --source ${source.id} --backfill $backfill, with the range that " +
                  "it was created with",
                s" --backfill $backfill"
              )
            case None if batch.app == TxnAppId.of(source.id, Layer.Silver) =>
              (s"run --source ${source.id} --layer silver", " --layer silver")
            case None => (s"run --source ${source.id}", "")
          }
          // An erasure goes on for a source that is disabled, and a run of it does not.
          val enabled =
            batch.app.backfill.fold(s". ${DisabledSource.enabledFirst(source.id)}")(_ => "")
          FailureClass.Transient ->
            (s"the batch $batch of ${source.id} is planned and not committed" +
              (if (others > 0) s", and $others more" else "") +
              ": it may have read the rows that this erasure is to delete, and the run that " +
              s"finishes it would write them after it. $nothing. Run its sequence, which " +
              s"finishes the batch ($run), or give the batch up (abandon-batch --source " +
              s"${source.id} --batch ${batch.seq} --reason <text>$ofItsSequence); $again$enabled")
        }

    /** Why the sequence of Silver of the source has not every row that Bronze has of it. */
    private def behind(state: Option[io.circe.Json]): Option[(FailureClass, String)] =
      for {
        _ <- targets.find(_.what == What.Silver)
        bronze <- targets.find(_.what == What.Bronze)
        head <- tables.standing(bronze.table).map(_.version)
        runIt = "Run the source into Silver, which brings it up to Bronze " +
          s"(run --source ${source.id} --layer silver)"
        why <- state match {
          case None =>
            Some(
              FailureClass.Transient ->
                (s"the sequence of Silver of ${source.id} has no state, and its next run " +
                  s"writes its rows again of what Bronze has (${bronze.name} is at version " +
                  s"$head): the rows that it has now are not known to be those of the key " +
                  s"that the run masks with, nor of what Bronze has. $runIt")
            )
          case Some(json) =>
            val cursor = cursorOf(source, json)
            maskedWithAnother(source, cursor, maskKeyOf, "this run")
              .map(FailureClass.Permanent -> _)
              .orElse(
                ranges.rowsAfter(bronze.table, source.id, cursor.bronzeVersion, head) match {
                  case Right(0L) if cursor.bronzeVersion <= head => None
                  case Right(rows) =>
                    Some(
                      FailureClass.Transient ->
                        (s"the sequence of Silver of ${source.id} is behind Bronze: it has read " +
                          s"${bronze.name} up to version ${cursor.bronzeVersion}, the table is " +
                          s"at version $head, and ${if (rows == 1) "1 row" else s"$rows rows"} " +
                          "of the source came after. Silver reads them by the files that those " +
                          "versions had, in which a row that is deleted from Bronze still is: " +
                          s"it would write it. $runIt")
                    )
                  case Left(unknown) =>
                    Some(
                      FailureClass.Transient ->
                        (s"the sequence of Silver of ${source.id} has read ${bronze.name} up to " +
                          s"version ${cursor.bronzeVersion}, the table is at version $head, and " +
                          "whether a row of the source came after is not known: " +
                          s"$unknown. $runIt")
                    )
                }
              )
        }
      } yield why

    private def maskKeyOf: Option[MaskKey] = maskKey

    /**
     * What the run has deleted by now, for a run that then stops: nothing, before it looks at
     * a table; and after that what its commits say, in the log of each table that it looked
     * at, whichever attempt made them. It stops having deleted that, and says so.
     */
    private def soFar: String = {
      def rows(count: Long): String = if (count == 1) "1 row" else s"$count rows"
      val did = lookedAt.flatMap { case (target, from) =>
        tables
          .deletedBy(target.table, start.id, from)
          .found
          .flatMap(_.delete)
          .map(delete => s"${rows(delete.rows)} from ${target.name}")
      }
      if (did.isEmpty) "This run deleted nothing"
      else
        s"This run had deleted ${did.mkString(", ")} by then, which stay deleted, and deletes " +
          "nothing more"
    }

    /**
     * Deletes the rows of the keys from one table, as far as an attempt before this one had
     * not: its `MERGE`, where the table has a row of a key; the files of the rows that a vector
     * hides, written again; and its checkpoint.
     *
     * @return the table as the run first found it and the commits of the run in it; none,
     *   where there is no table there
     */
    private def deleted(
        target: Target,
        shapes: Shapes,
        turn: WriterEpoch,
        epochs: Seq[WriterEpoch]
    ): Option[Erased] = {
      leased.verify()
      tables.standing(target.table).map { stands =>
        // Once, whichever attempt: the version that every commit of the run there is after.
        val looked = leased.deletingFrom { _ =>
          Deletion(
            target.name,
            target.lease,
            stands.version,
            stands.keepsFiles.toMillis,
            stands.keepsLog.toMillis,
            stands.deletionVectors
          )
        }
        if (!lookedAt.exists(_._1.lease == target.lease)) lookedAt :+= target -> looked.from
        // Once it has looked at the table itself, which is what lets it say what another did
        // there, and before it deletes anything.
        if (!saidOfTheOthers(target.lease)) {
          sayOfTheOthers(target)
          saidOfTheOthers += target.lease
        }
        // What an attempt of this run committed before the run failed is not done again.
        def did =
          tables.deletedBy(target.table, start.id, looked.from).found.getOrElse(Deleted.Nothing)
        // A `MERGE` that no row is for commits nothing (`DeltaErasureContractSpec`).
        if (did.delete.isEmpty)
          inItsCommits(target, turn, epochs) { session =>
            val matching = shapes.of(target, keys.in(session))
            DeltaTable
              .forPath(session, target.table.uri)
              .as(Of.Table)
              .merge(matching.keys.as(Of.Keys), matching.condition)
              .whenMatched()
              .delete()
              .execute(): Unit
          }
        // Asked of a table that has a vector alone, whether it is of this run or of one before
        // it: a purge writes again what a `MERGE` wrote in a table that keeps change data,
        // vector or none (`DeltaErasureContractSpec`).
        if (did.purge.isEmpty && tables.hidesRows(target.table))
          inItsCommits(target, turn, epochs)(purged(target, _))
        // Before its checkpoint, which is when Delta lets the commits that are old enough go
        // from the log: the state of each sequence that writes the table, as the commit of its
        // last batch says it (ADR-0037 §2). A save that fails ends the attempt here.
        if (target.what != What.SetApart) {
          val before = saved.getOrElse(target.lease, Vector.empty)
          val found = saver.save(
            start.id,
            target.name,
            target.table,
            CommitContext.forRun(start.id.uuid, turn, epochs)
          )
          saved += target.lease -> found.map { now =>
            before
              .find(was =>
                was.saidAt.nonEmpty && was.sequence == now.sequence && was.batch == now.batch
              )
              .getOrElse(now)
          }
        }
        // After its commits, whether it made any: the commits before this one go from the log
        // of the table together, once they are old enough.
        tables.checkpointed(target.table): Unit
        Erased(target.name, target.what, looked, did, saved.getOrElse(target.lease, Vector.empty))
      }
    }

    /**
     * Writes again, without them, the files in which a deletion vector hides a row
     * (`DeltaErasureContractSpec`).
     */
    private def purged(target: Target, session: SparkSession): Unit =
      // Of SQL alone. The location is the engine's own, of the profile and of the name of a
      // source; a backtick in it is written twice.
      session
        .sql(s"REORG TABLE delta.`${target.table.uri.replace("`", "``")}` APPLY (PURGE)")
        .collect(): Unit

    /**
     * Does `what` to a table in a session of its own, made of that of the run, with its
     * LogStore, in which each commit says its run and that it is of an erasure, held to the
     * epoch of the run and to that of every lease that it holds. What a `MERGE` is given there
     * is not copied by Delta before it is read: it is rows that are fixed.
     */
    private def inItsCommits(target: Target, turn: WriterEpoch, epochs: Seq[WriterEpoch])(
        what: SparkSession => Unit
    ): Unit = {
      leased.verify()
      confinement.confine(target.table)
      val own = spark.newSession()
      own.conf.set(
        Profile.EngineSpark.CommitUserMetadata,
        CommitMetadata.deletion(start.id, start.source, start.txnAppId, RunKind.Erase)
      )
      own.conf.set(BatchWrite.Merge.Copies, BatchWrite.Merge.NoCopy)
      val context = CommitContext.forRun(start.id.uuid, turn, epochs)
      try context.attribute(what(own))
      finally contention = Some(contention.getOrElse(0L) + context.contention)
    }

    /**
     * Deletes all that the staging of the source in Silver holds, whatever its log says
     * (`SilverStaging.swept`): no batch of the source is planned, and no run of it is under
     * way, so nothing that is there is anybody's.
     *
     * @return how many files were deleted
     */
    private def sweptStaging(turn: WriterEpoch, epochs: Seq[WriterEpoch]): Long = {
      val staging = new SilverStaging(
        spark,
        confinement,
        tables,
        CommitContext.forRun(start.id.uuid, turn, epochs),
        SilverStaging.By(start.id, source.id, start.txnAppId)
      )
      val table = locator.locate(Staging.table(source.id, Layer.Silver))
      def swept(): Long = staging.swept(table, () => leased.verify(), timing.ttl)
      // A directory with no table keeps what was written within the time of a lease, which a
      // sweep cannot tell from what a run that took the lease over wrote (`SilverStaging.swept`).
      // They are rows of a batch, whole: the run waits for them to be that old, with its lease,
      // and sweeps again. Nothing writes there meanwhile but a run that took its lease.
      val giveUp = System.nanoTime() + 2 * timing.ttl.toNanos + StagingMargin.toNanos
      // Of a directory with no table alone: a table is emptied and vacuumed whole.
      def left: Long = if (tables.shapeOf(table).nonEmpty) 0L else staging.left(table)
      @scala.annotation.tailrec
      def all(deleted: Long): Long =
        if (left == 0) deleted
        else if (System.nanoTime() > giveUp)
          throw new IllegalStateException(
            s"the staging of ${source.id} in Silver has files that were written while the run " +
              s"${start.id} held the lease of its sequence"
          )
        else {
          Thread.sleep(Look.toMillis)
          all(deleted + swept())
        }
      val first = swept()
      if (left > 0)
        log.info(
          s"the run ${start.id} waits for what is left in the staging of ${source.id}, which " +
            s"has no table, to be ${Durations.render(timing.ttl)} old: the time of a lease"
        )
      all(first)
    }

    /** Ends the run well, with what its commits say that it did in each table. */
    private def done(erased: Seq[Erased], swept: Option[Long], notOfSilver: Long): Outcome = {
      def ending = RunEnd.Succeeded(counts)
      val did = Outcome.Done(
        start.id,
        keys.size,
        erased,
        swept,
        source.quarantine.retention,
        "",
        notOfSilver
      )
      val message = saidOf(did, source)
      if (leased.finish(ending, erased.map(one => one.looked.lease -> one.deleted))) {
        erased.foreach(late)
        log.info(message)
        did.copy(message = message)
      } else lostTo(start, LeaseLoss.TakenOver.reason)
    }

    /**
     * Warns of a table that keeps its files, or its log, for so long that what is deleted is
     * there a month after: the month that whoever asked is to be answered in.
     */
    private def late(one: Erased): Unit = {
      val keeps = one.looked.keepsFilesMillis.max(one.looked.keepsLogMillis).millis
      if (one.deleted.delete.nonEmpty && !tables.cleansItsLog(locator.locate(one.table)))
        log.warn(
          s"${one.table} does not clean its log (delta.enableExpiredLogCleanup is false): the " +
            "least and greatest values of the key of the rows that the run deleted from it " +
            "stay in its log, whatever it says that it keeps it for, and no vacuum takes " +
            "them. A table that is to forget a row cleans its log"
        )
      if (one.deleted.delete.nonEmpty && keeps + LogCleanedBy > Month)
        log.warn(
          s"${one.table} keeps a file that it has no longer for " +
            s"${Durations.render(one.looked.keepsFilesMillis.millis)} " +
            "(delta.deletedFileRetentionDuration) and its log for " +
            s"${Durations.render(one.looked.keepsLogMillis.millis)} " +
            "(delta.logRetentionDuration): what the run deleted from it is in its files, or " +
            "the least and greatest values of its key in its log, for longer than " +
            s"${Durations.render(Month)} after this, whenever it is vacuumed. A table that " +
            "is to forget a row within a month keeps both for less: seven days is what the " +
            "guide gives"
        )
    }

    private def sayOfTheOthers(target: Target): Unit =
      leased.unsaidDeletions(target.lease).foreach { other =>
        val looked = tables.deletedBy(target.table, other.run, other.from)
        val found = looked.found.getOrElse(Deleted.Nothing)
        if (leased.foundOfADeletion(other.run, target.lease, found, looked.from)) {
          val did = found.delete match {
            case Some(deleted) =>
              s"had deleted ${rows(deleted.rows)} from it, in its version ${deleted.version}"
            case None if looked.whole =>
              "had committed nothing: the log of the table has no commit of it after version " +
                s"${other.from}, where it looked at the table from. It deleted nothing there"
            // The log lets its commits go after a time, at a checkpoint.
            case None =>
              "may have deleted from it, and that is not known: the log of the table no " +
                s"longer keeps its commits before version ${looked.from}, and it looked at " +
                s"the table from version ${other.from}. No commit of it is among those that " +
                "the log keeps"
          }
          val ended =
            if (other.ended == RunStatus.Failed) "failed, and said nothing of what it did"
            else "ended halfway and is marked ABANDONED"
          log.info(
            s"the run ${other.run}, which was to delete from ${target.name} and $ended, $did. " +
              s"The run ${start.id} looked for it in the log of the table, at " +
              s"${target.table.uri}, and it is recorded"
          )
        }
      }
  }

  /**
   * An end that the run could not learn of, within its budget (ADR-0022 §6): what it did, or
   * did not, is in the control plane and in the log of each table, and nothing more is told.
   */
  private def unsettled(
      leased: LeasedRun,
      classed: RunFailedException,
      failure: Throwable
  ): Outcome = {
    val start = leased.start
    leased.close()
    val message = s"the run ${start.id} could not learn whether the transaction that ends it " +
      s"was committed: ${classed.getMessage}. What happened is in the control plane: its run " +
      "is either ended, or running with its leases running out. What it deleted is said by " +
      "its commits in the log of each table, and an erasure that is asked for again, with " +
      "the same keys, deletes what is left"
    log.error(message, failure)
    Outcome.Failed(start.id, classed.failure, message)
  }

  /**
   * Ends the run as failed, with its leases given up, and says so. A control plane that has the
   * run ended already ended it for a run that took a lease of it over: the erasure lost it.
   */
  private def fail(
      leased: LeasedRun,
      failure: FailureClass,
      message: String,
      ending: (FailureClass, String) => RunEnd
  ): Outcome = {
    val start = leased.start
    val told =
      try Right(leased.finish(ending(failure, message)))
      catch { case NonFatal(untold) => Left(untold) }
    told match {
      case Right(false) => lostTo(start, LeaseLoss.TakenOver.reason)
      case Right(true) =>
        log.error(s"the run ${start.id} of ${start.source} failed ($failure): $message")
        Outcome.Failed(start.id, failure, message)
      case Left(untold) =>
        log.warn(
          s"the control plane gave no answer, and may not have been told that the run " +
            s"${start.id} failed ($failure). It is reported as it failed all the same. If it " +
            "was not told, the leases of the run expire, and the run that takes one over ends " +
            "this one",
          untold
        )
        Outcome.Failed(start.id, failure, message)
    }
  }

  /** Ends a run that lost a lease: running again later does what it did not. */
  private def stopped(
      leased: LeasedRun,
      loss: LeaseLoss,
      attempt: Attempt,
      failedWith: Option[Throwable]
  ): Outcome = {
    val start = leased.start
    failedWith.foreach { failure =>
      log.error(
        s"the run ${start.id} failed after it lost a lease (${loss.reason}), and ends as a " +
          "run that lost its lease. What it failed with follows: the error of a job of Spark " +
          "that was stopped is expected, and any other is to be looked into",
        failure
      )
    }
    val message = lost(start, loss.reason)
    loss match {
      case LeaseLoss.TakenOver => leased.close()
      case _: LeaseLoss.NotRenewed =>
        try leased.finish(attempt.ending(FailureClass.Transient, message)): Unit
        catch { case NonFatal(_) => () }
    }
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }

  /**
   * An erasure whose commit was refused for an epoch: that lease is another run's. Its row says
   * `ABANDONED`, written by the run that took the lease. A commit that was refused deleted
   * nothing.
   */
  private def fenced(leased: LeasedRun, refused: EpochNotInForceException): Outcome = {
    val start = leased.start
    val message = s"the run ${start.id} lost the lease of ${refused.epoch.key}: " +
      s"${refused.getMessage}. What it had deleted by then stays deleted, and what it had not " +
      "is not: an erasure that is asked for again, with the same keys, deletes it"
    leased.close()
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }

  /** What is said of a run that lost a lease, by its command and in its row. */
  private def lost(start: RunStart, reason: String): String =
    s"the run ${start.id} lost a lease that it held: $reason. What it had deleted by then " +
      "stays deleted, and what it had not is not: an erasure that is asked for again, with " +
      "the same keys, deletes it"

  private def lostTo(start: RunStart, reason: String): Outcome = {
    val message = lost(start, reason)
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }
}

object Erasures {
  private val log = LoggerFactory.getLogger(classOf[Erasures])

  // How often a run that waits for a lease looks at it again.
  private val Look = 200.millis

  // What a run waits for the files of a staging with no table beyond twice the time of a lease:
  // the clock of a file is that of its disk.
  private val StagingMargin = 10.seconds

  /** The month that a person who asks to be forgotten is to be answered in. */
  val Month: FiniteDuration = 30.days

  /**
   * What a log is cleaned by, at the latest, after the time that its table keeps it for: Delta
   * tells what is old enough by the day (`DeltaErasureContractSpec`).
   */
  val LogCleanedBy: FiniteDuration = 1.day

  private def rows(count: Long): String = if (count == 1) "1 row" else s"$count rows"

  /** What the condition of a `MERGE` names a row of the table by, and a row of the keys. */
  private object Of {
    val Table = "t"
    val Keys = "k"
  }

  /**
   * The keys that an erasure is given: one value for each column of the key of its source, in
   * the order of the configuration, as text. They are the keys of a person, and are said
   * nowhere: what this says of itself is how many they are.
   */
  final class Keys private (
      columns: Vector[String],
      values: Vector[Vector[String]],
      places: Vector[Int],
      where: Int => String
  ) {

    /** How many keys they are. */
    def size: Long = values.size.toLong

    /** How the key at a place among those given is said: by where it was given, and no value. */
    def said(place: Int): String = where(place)

    /**
     * Each key with its place among those given, the first time that it was: the text of each
     * of its columns, as it was given. For what is asked of a text with no session
     * (`ExactText`), and for nothing that is said or written anywhere.
     */
    private[erasure] def given: Vector[(Int, Vector[String])] = places.zip(values)

    /**
     * The keys as rows of `session`, each column under its place (`givenAs`), as text, with the
     * place of the key among those that were given (`Place`), the first time that it was: rows
     * that are fixed, of which a plan says the columns and no value.
     */
    private[erasure] def in(session: SparkSession): DataFrame =
      session.createDataFrame(
        values.zip(places).map { case (key, place) => Row.fromSeq(key :+ place) }.asJava,
        StructType(
          columns.indices.map(index => StructField(givenAs(index), StringType)) :+
            StructField(Place, IntegerType)
        )
      )

    override def toString: String = s"${values.size} keys of (${columns.mkString(", ")})"
  }

  object Keys {

    /**
     * @param values the keys, each with one value for each column of the key of `source`, in
     *   the order in which the configuration says them
     * @param where how the key at a place among those given, from 1, is said to whoever gave
     *   them: by that place, unless they were given some other way that says more, as the
     *   lines of a file do
     * @return the keys, each once; or what is wrong with them, by the place of a key among
     *   those given and never by a value of it
     */
    def of(
        source: Source,
        values: Seq[Seq[String]],
        where: Int => String = place => s"the key $place"
    ): Either[String, Keys] = {
      val columns = source.keys.map(_.value)
      val wrong = values.zipWithIndex.collectFirst {
        case (key, index) if key.size != columns.size =>
          s"${where(index + 1)} has ${key.size} values, and the key of ${source.id} has " +
            s"${columns.size} (${columns.mkString(", ")})"
        case (key, index) if key.exists(value => value == null || value.isEmpty) =>
          s"${where(index + 1)} has no value for a column of the key of ${source.id} " +
            s"(${columns.mkString(", ")}): a row with nothing in its key is the row of no key"
      }
      if (columns.isEmpty)
        Left(
          s"${source.id} has no key (keys), and an erasure deletes the rows of a person by " +
            "the key of each"
        )
      else if (values.isEmpty) Left("no key was given, and an erasure is of one key or more")
      else
        wrong.toLeft {
          val once = values.map(_.toVector).zipWithIndex.distinctBy(_._1).toVector
          new Keys(columns, once.map(_._1), once.map(_._2 + 1), where)
        }
    }
  }

  /** The column of the rows of the keys that has the place of a key among those given. */
  private val Place = "place"

  /**
   * What the keys of an erasure are to the tables of its source, read before anything is
   * deleted, and with no value of a key in it.
   *
   * @param noValues the keys that are no value of a column of the key as the table of Bronze
   *   has it, each by its place among those given and the column: the keys of no row
   * @param notExact the keys that are a value of each column and are not written exactly as
   *   one (`ExactText`): read as its type, such a key is another value
   * @param notOfSilver how many of the others Silver cannot type as it types its key: the
   *   keys of rows that Silver set apart, if of any, and of no row of its table
   */
  final private case class Read(
      noValues: Seq[(Int, String)],
      notExact: Seq[Inexact],
      notOfSilver: Long
  )

  /**
   * A key that is not written exactly as a value of a column of the key.
   *
   * @param place its place among the keys that were given
   * @param kind the type that it is read as there, as Spark says it
   * @param ofSilver whether the type is the one that Silver gives the column, of a column that
   *   Bronze has as text; else it is the type of the column in Bronze
   */
  final private case class Inexact(place: Int, column: String, kind: String, ofSilver: Boolean)

  /** The column of the rows of the keys that has the value of the column `index` of a key. */
  private def givenAs(index: Int): String = s"g$index"

  /** What a table is to the source of an erasure. */
  sealed abstract class What(val named: String)

  object What {
    case object Silver extends What("silver")
    case object Bronze extends What("bronze")

    /** What Silver set apart of the rows of the source: its quarantine. */
    case object SetApart extends What("set apart by silver")
  }

  /** A table that an erasure deletes from, with the lease of its compaction. */
  final private case class Target(
      name: RelativePath,
      table: TableLocation,
      lease: LeaseKey,
      what: What
  )

  /** The keys as a table has those of its rows, and what tells the rows of a key there. */
  final private case class Matching(keys: DataFrame, condition: Column)

  /**
   * How the rows of a key are told in each table of a source, of the columns that its table of
   * Bronze has, which is what a key is read by.
   */
  final private class Shapes(
      source: Source,
      bronze: Option[StructType],
      silver: Option[SilverSchema],
      maskKey: Option[MaskKey]
  ) {
    private val names = source.keys.map(_.value)

    private def caseAside(name: String): String = name.toLowerCase(Locale.ROOT)
    private def quoted(name: String): String = s"`${name.replace("`", "``")}`"
    private def ofTheTable(name: String): Column = col(s"${Of.Table}.${quoted(name)}")
    private def ofTheKeys(name: String): Column = col(s"${Of.Keys}.${quoted(name)}")

    // Each column of the key as the table of Bronze has it, in the order of the key.
    private def fields(columns: StructType): Vector[StructField] = names.map { name =>
      columns.find(field => caseAside(field.name) == caseAside(name)).getOrElse {
        throw RunFailedException.permanent(
          s"the table of Bronze of ${source.id} has no column $name, of the key of the " +
            "source: a key is read as that column has it, and nothing was deleted"
        )
      }
    }

    // What Silver makes of each column of the key, before it masks it: its type.
    private def typed(columns: StructType): Vector[Option[Column => Column]] =
      fields(columns).map { field =>
        silver.flatMap { schema =>
          schema.columns
            .find(column => caseAside(column.bronze) == caseAside(field.name))
            .map(column => (value: Column) => column.read.cast.of(value))
        }
      }

    // What Silver reads each column of the key by, where it takes the column.
    private def readBySilver(columns: StructType): Vector[Option[SilverSchema.Read]] =
      fields(columns).map { field =>
        silver.flatMap { schema =>
          schema.columns
            .find(column => caseAside(column.bronze) == caseAside(field.name))
            .map(_.read)
        }
      }

    /**
     * What the keys are to the tables, with nothing deleted: collected of their rows, which are
     * fixed, as places and counts alone. Nothing, for a source with no table of Bronze.
     *
     * A key is first a value of each of its columns, as Bronze has them, by the cast of Spark.
     * Then it is written exactly as one (`ExactText`), which is asked of its text here: as the
     * type of the column in Bronze, and, of a column that Bronze has as text, as the type that
     * Silver gives it, where Silver gives the text a value at all. A text that Silver gives no
     * value is the key of the rows that have it as it is, which Silver set apart.
     */
    def read(keys: Keys, session: SparkSession): Read =
      bronze.fold(Read(Nil, Nil, 0L)) { columns =>
        val asked = keys.in(session)
        val ofBronze = fields(columns)
        val bySilver = readBySilver(columns)
        val looked = ofBronze.indices.flatMap { index =>
          val value = col(Erasures.givenAs(index)).try_cast(ofBronze(index).dataType)
          Seq(
            value.isNull.as(s"n$index"),
            // Whether Silver gives it a value: none, of a column that Silver does not take.
            bySilver(index).fold(lit(false))(_.cast.of(value).isNotNull).as(s"t$index")
          )
        }
        // For each key, by its place: of each column, whether it is no value of it in Bronze,
        // and whether Silver gives it one.
        val found = asked
          .select(col(Erasures.Place) +: looked: _*)
          .collect()
          .toSeq
          .map { row =>
            row.getInt(0) -> ofBronze.indices.map { index =>
              (row.getBoolean(1 + 2 * index), row.getBoolean(2 + 2 * index))
            }
          }
          .toMap
        val each = keys.given.sortBy(_._1)
        val noValues = each.flatMap { case (place, _) =>
          ofBronze.indices
            .find(index => found(place)(index)._1)
            .map(index => place -> ofBronze(index).name)
        }
        val notExact = each
          .filterNot { case (place, _) => noValues.exists(_._1 == place) }
          .flatMap { case (place, texts) =>
            ofBronze.indices.iterator
              .flatMap { index =>
                val field = ofBronze(index)
                if (!ExactText.of(field.dataType, texts(index)))
                  Some(Inexact(place, field.name, field.dataType.simpleString, ofSilver = false))
                else
                  bySilver(index)
                    .filter(_ => found(place)(index)._2)
                    .filterNot(_.cast.exactly(texts(index)))
                    .map(read => Inexact(place, field.name, read.to.simpleString, ofSilver = true))
              }
              .nextOption()
          }
        val notOfSilver =
          silver.filter(_ => noValues.isEmpty && notExact.isEmpty).fold(0L) { schema =>
            val named = asked.select(names.indices.map { index =>
              col(Erasures.givenAs(index)).as(names(index))
            }: _*)
            SilverChanges
              .keysOf(named, source.id, schema, columns, maskKey)
              .where(!col(SilverChanges.Told))
              .count()
          }
        Read(noValues, notExact, notOfSilver)
      }

    /**
     * @param asked the keys, as text, each column under its place
     * @throws RunFailedException a permanent failure, for a table whose rows cannot be told by
     *   the key: there is no table of Bronze to read a key by
     */
    def of(target: Target, asked: DataFrame): Matching = {
      val columns = bronze.getOrElse {
        throw RunFailedException.permanent(
          s"${target.name} is there and the table of Bronze of ${source.id} is not: a key is " +
            "read as the columns of that table have it, and nothing was deleted from " +
            s"${target.name}"
        )
      }
      val ofBronze = fields(columns)
      val asSilver = typed(columns)
      // As Bronze has a value, and as Silver types it: a text that is no value of the column
      // is nothing, and the key of no row.
      def asBronzeHasThem: DataFrame = asked.select(ofBronze.indices.flatMap { index =>
        val value = col(Erasures.givenAs(index)).try_cast(ofBronze(index).dataType)
        value.as(s"b$index") +: asSilver(index).map(_(value).as(s"s$index")).toSeq
      }: _*)
      def sameAs(row: Int => Column): Column =
        ofBronze.indices
          .map { index =>
            val asItIs = row(index) === ofTheKeys(s"b$index")
            asSilver(index).fold(asItIs)(typed =>
              asItIs || typed(row(index)) === ofTheKeys(s"s$index")
            )
          }
          .reduce(_ && _)
      target.what match {
        case What.Bronze =>
          Matching(
            asBronzeHasThem,
            ofTheTable(EngineColumns.SourceId) === lit(source.id.value) &&
              sameAs(index => ofTheTable(ofBronze(index).name))
          )
        case What.SetApart =>
          // What Silver sets apart is the row of Bronze whole, as text.
          val row = from_json(ofTheTable(Quarantine.RawRecord), StructType(ofBronze))
          Matching(asBronzeHasThem, sameAs(index => row.getField(ofBronze(index).name)))
        case What.Silver =>
          val schema = silver.getOrElse {
            throw new IllegalStateException(s"${source.id} has a table of Silver and no schema")
          }
          val named = asked.select(names.indices.map { index =>
            col(Erasures.givenAs(index)).as(names(index))
          }: _*)
          val told = SilverChanges
            .keysOf(named, source.id, schema, columns, maskKey)
            .where(col(SilverChanges.Told))
          val keyNames = schema.keyNames
          Matching(
            told.select(
              keyNames.indices.map(index => col(quoted(keyNames(index))).as(s"k$index")): _*
            ),
            keyNames.indices.foldLeft(
              ofTheTable(EngineColumns.SourceId) === lit(source.id.value)
            ) { (condition, index) =>
              condition && ofTheTable(keyNames(index)) === ofTheKeys(s"k$index")
            }
          )
      }
    }
  }

  private object Shapes {

    /**
     * @throws RunFailedException a permanent failure, for a source whose columns Silver cannot
     *   take as its configuration says them: its rows there are not told by a key
     */
    def of(
        source: Source,
        targets: Seq[Target],
        tables: DeltaTableTransactions,
        maskKey: Option[MaskKey],
        nothing: String
    ): Shapes = {
      val bronze = targets.find(_.what == What.Bronze).flatMap(one => tables.schemaOf(one.table))
      val silver = for {
        _ <- targets.find(_.what == What.Silver)
        columns <- bronze
      } yield SilverSchema
        .of(source, columns)
        .fold(
          reasons =>
            throw RunFailedException.permanent(
              s"$nothing: Silver does not take the columns of ${source.id} " +
                s"as its configuration says them, and a key is typed as Silver types it. " +
                reasons.mkString("; ")
            ),
          identity
        )
      new Shapes(source, bronze, silver, maskKey)
    }
  }

  /**
   * What an erasure did in one table.
   *
   * @param looked how the table stood when the run first looked at it
   * @param deleted the commits that it made there: none, where the table had no row of a key
   * @param saved what it found saved there of the state of each sequence that writes the table,
   *   and saved, before its checkpoint (ADR-0037 §2)
   */
  final case class Erased(
      table: RelativePath,
      what: What,
      looked: Deletion,
      deleted: Deleted,
      saved: Vector[SavedStates.Found] = Vector.empty
  ) {

    /** How many rows it deleted there. */
    def rows: Long = deleted.delete.fold(0L)(_.rows)
  }

  /** What a run that ended well says that it did, for a person. */
  private def saidOf(done: Outcome.Done, source: Source): String = {
    val keys = if (done.keys == 1) "1 key" else s"${done.keys} keys"
    val ofEach = done.erased.map { one =>
      val until =
        s"they are in the files that the table had until a vacuum of it that comes " +
          s"${Durations.render(one.looked.keepsFilesMillis.millis)} after this, and the least " +
          "and greatest values of its key in its log until one that comes " +
          s"${Durations.render(one.looked.keepsLogMillis.millis)} after"
      one.deleted.delete match {
        case None => s"${one.table} has no row of them"
        case Some(deleted) =>
          s"${rows(deleted.rows)} from ${one.table}, in its version ${deleted.version}" +
            one.deleted.purge.fold("")(purged =>
              s" (the table deletes rows by vectors, and their files were written again " +
                s"without them in its version ${purged.version})"
            ) + s": $until"
      }
    }
    val there =
      if (done.erased.isEmpty) s"${source.id} has no table yet, and there was nothing to delete"
      else ofEach.mkString("; ")
    val staging = done.swept.fold("")(files =>
      s". The staging of the source was swept (${if (files == 1) "1 file" else s"$files files"})"
    )
    val untyped =
      if (done.notOfSilver == 0) ""
      else
        s". ${if (done.notOfSilver == 1) "1 of the keys is"
          else s"${done.notOfSilver} of the keys are"} " +
          "no value of the key as Silver types it, and the key of no row of its table: of " +
          "rows that it set apart, if of any"
    s"the run ${done.run} erased $keys of ${source.id}: $there$staging$untyped. The records that " +
      "Bronze rejected of the source are text that was not read as a row, which no key " +
      s"tells: they are deleted once they are ${Durations.render(done.keepsRejected)} old " +
      s"(quarantine.retention), by expire-quarantine --source ${source.id}" +
      StateSaver.told(done.erased.flatMap(_.saved))
  }

  /**
   * What an erasure would delete now (`wouldErase`).
   *
   * @param keys how many keys it was given
   * @param tables how many rows of them each table of the source that is there has
   * @param notOfSilver how many of the keys are no value of the key as Silver types it
   */
  final case class Would(keys: Long, tables: Seq[(RelativePath, What, Long)], notOfSilver: Long)

  sealed trait Outcome {
    def run: RunId
  }

  object Outcome {

    /**
     * The run ended well.
     *
     * @param keys how many keys it was given
     * @param erased what it did in each table that is there, in the order in which it did
     * @param swept how many files it deleted from the staging of the source; none, for a
     *   source with no table of Silver, which has no staging
     * @param keepsRejected for how long the source keeps a record that it rejected
     * @param notOfSilver how many of the keys are no value of the key as Silver types it: the
     *   keys of no row of its table
     */
    final case class Done(
        run: RunId,
        keys: Long,
        erased: Seq[Erased],
        swept: Option[Long],
        keepsRejected: FiniteDuration,
        message: String,
        notOfSilver: Long = 0L
    ) extends Outcome

    /**
     * Another run holds a lease that the run is started with, its own or that of the
     * compaction of one of its tables, or waits for it: nothing was done, and the run is
     * recorded.
     *
     * @param lease the lease
     * @param table the table whose compaction the lease is of; none, for the lease of the run
     *   itself, that of the regular sequence of its source in Bronze
     * @param holderIs what the run that holds the lease of a table is; none, for the lease of
     *   the sequence
     * @param awaited whether `holder` waits for the lease, and does not hold it
     */
    final case class Skipped(
        run: RunId,
        lease: LeaseKey,
        table: Option[RelativePath],
        holder: RunId,
        until: Instant,
        holderIs: Option[LeasedRun.TableHolder],
        awaited: Boolean
    ) extends Outcome

    /** The run failed: as its row says, where it has one. */
    /**
     * @param stopped whether the run failed because whoever started it asked it to stop, while
     *   it waited for its leases: it deleted nothing
     */
    final case class Failed(
        run: RunId,
        failure: FailureClass,
        message: String,
        stopped: Boolean = false
    ) extends Outcome
  }
}
