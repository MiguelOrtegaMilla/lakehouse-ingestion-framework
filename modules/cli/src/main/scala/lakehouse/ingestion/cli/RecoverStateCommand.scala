package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Path

import scala.util.control.NonFatal

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.{
  ConfigVersion,
  ConnectorKind,
  FileConnectorConfig,
  Profile,
  SecretResolver,
  Source,
  SourceId
}
import lakehouse.ingestion.core.control.{
  BackfillId,
  FailureClass,
  Layer,
  LeaseTiming,
  OperatorRequest,
  SourceLayer
}
import lakehouse.ingestion.engine.control.{Backfills, ControlDatabase, ProcessedFiles}
import lakehouse.ingestion.engine.files.Landing
import lakehouse.ingestion.engine.operator.OperatorActions.{
  Outcome,
  Recovered,
  WatermarkReset,
  WouldRecover
}
import lakehouse.ingestion.engine.operator.StateRecovery.Look
import lakehouse.ingestion.engine.operator.{OperatorActions, StateRecovery}
import lakehouse.ingestion.engine.{Failures, FaultHooks}
import org.apache.spark.sql.SparkSession

/**
 * The command `recover-state`: the state of a sequence taken from the table that it writes
 * (ADR-0037 §9), for a control plane that does not have what the table has. One that was made
 * anew over the lake, or restored from a copy that is earlier than its tables; or a table that
 * another control plane, which is stopped for good, wrote or took over.
 *
 * The table says the state of each sequence that writes it: in the commit of its last batch,
 * and saved there before that commit leaves the log. The command takes it from there, says it
 * in the table as that of this control plane, and writes it down, with the numbers of the
 * batches that the tables of the sequence have and the files that the rows of the table name,
 * in one transaction. Where the control plane and the table say the same there is nothing to
 * recover: it says so, and touches nothing. A state that nothing says is '''lost''': nothing
 * is deduced, and nothing is written, unless the operator gives one.
 *
 * In two ways:
 *
 *  - `--source <id>`: one sequence of the source. Its regular one in Bronze; that in Silver
 *    (`--layer silver`), which is recovered after Bronze; or that of a backfill of it
 *    (`--backfill <id>`);
 *  - `--all`: every sequence of every source of the configuration, in the two layers, with
 *    the backfills that the control plane has or that a table has batches of. Each on its
 *    own: one that is lost, refused or busy does not stop the others.
 *
 * `--dry-run` says what it would do, and writes nothing: it takes no lease and is no run, so
 * what it says is a picture of a moment, which a run of the sequence, or an action on it, may
 * change. That of `--all` is the summary to decide by: what is well, what is recovered, what
 * is lost, the backfills that are not finished, and the files that would be read again.
 *
 * '''Its code''' (discovery §14.1): 0 the state was recovered, or there was nothing to
 * recover; 2 a run holds the lease of the sequence; 3 a database did not answer, or the action
 * lost its lease; 4 refused, with nothing changed: the state is lost, another command is the
 * way on, or the configuration is not valid. Of several sequences, that of the one that ended
 * worst, as `save-state --due` has it. A dry run ends as the action would: 4 where a sequence
 * is lost or refused.
 */
private[cli] object RecoverStateCommand {

  /** Which sequence of a source. */
  sealed trait Which

  object Which {
    final case class Regular(layer: Layer) extends Which
    final case class OfBackfill(id: BackfillId) extends Which
  }

  /**
   * One sequence of a source.
   *
   * @param request who asks, and why; none, for a dry run
   * @param given the state to go on from, for one that is lost
   */
  def ofSource(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      which: Which,
      request: Option[OperatorRequest],
      given: Option[WatermarkReset],
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits,
      hooks: FaultHooks = FaultHooks.Off
  ): Int =
    SourceCommand.prepared[Unit](
      profilePath,
      sourcesPath,
      id,
      secrets,
      out,
      err,
      reads = false,
      operator = true,
      done = "changed",
      waits = waits,
      before = (_, source) =>
        Either.cond(
          which != Which.Regular(Layer.Silver) || source.targets.silver.nonEmpty,
          (),
          Seq(
            s"the source ${source.id.value} has no table of Silver (targets.silver): there is " +
              "no Silver of it to recover"
          )
        )
    ) { (ready, _) =>
      val actions = actionsOf(ready.profile, ready.database, ready.spark, hooks)
      val of = which match {
        case Which.Regular(layer) => sequenceOf(ready.profile, ready.source, layer, None, secrets)
        case Which.OfBackfill(backfill) =>
          sequenceOf(ready.profile, ready.source, Layer.Bronze, Some(backfill), secrets)
      }
      guarded(err) {
        request match {
          case Some(asked) =>
            said(actions.recover(of, ready.config, asked, given), of, out, err)
          case None =>
            val would = actions.wouldRecover(of)
            wouldSay(would, of, out)
            out.println(Picture)
            codeOf(would.look)
        }
      }
    }

  /**
   * Every sequence of every source of the configuration.
   *
   * @param stop whether the process was asked to stop: the source at hand is finished, and no
   *   other is started
   */
  def all(
      profilePath: Path,
      sourcesPath: Path,
      request: Option[OperatorRequest],
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      stop: Stop = Stop.Never,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits
  ): Int = {
    val summary = Vector.newBuilder[(StateRecovery.Of, Either[WouldRecover, Recovered])]
    val ended = SourceCommand
      .several[Source](
        profilePath,
        sourcesPath,
        secrets,
        err,
        done = "changed",
        waits = waits,
        goesOn = () =>
          stop.requested match {
            case None => true
            case Some(signal) =>
              err.println(
                s"warning: ${Stop.name(signal)} came between two sources: the sequences of " +
                  "the sources after it were not looked at."
              )
              false
          }
      )((sources, _) => Right(sources.sortBy(_.id.value).map(source => source.id -> source))) {
        (among, source) =>
          val actions = actionsOf(among.profile, among.database, among.spark, FaultHooks.Off)
          val config = ConfigVersion.of(among.profile, source)
          guarded(err) {
            val codes = sequencesOf(among, source, actions, secrets).map { of =>
              request match {
                case Some(asked) =>
                  val recovered = actions.recover(of, config, asked, None)
                  summary += of -> Right(recovered)
                  said(recovered, of, out, err)
                case None =>
                  val would = actions.wouldRecover(of)
                  summary += of -> Left(would)
                  wouldSay(would, of, out)
                  codeOf(would.look)
              }
            }
            SaveStateCommand.worst(codes)
          }
      }
    summed(summary.result(), dryRun = request.isEmpty, out)
    ended.fold(identity, SaveStateCommand.worst)
  }

  private val Picture =
    "This is a dry run: no lease was taken and nothing was written. It is a picture of a " +
      "moment, which a run of the sequence, or an action on it, may change."

  /**
   * The sequences of a source, in the order that they are recovered in: Bronze, its
   * backfills, those that the control plane has and those that its table has batches of, and
   * then Silver, whose state is how far it has read Bronze.
   */
  private def sequencesOf(
      among: SourceCommand.Among,
      source: Source,
      actions: OperatorActions,
      secrets: SecretResolver
  ): Vector[StateRecovery.Of] = {
    val bronze = sequenceOf(among.profile, source, Layer.Bronze, None, secrets)
    val known = among.database
      .run(Backfills.of(_, source.id))
      .filter(_.layer == Layer.Bronze)
      .map(_.id)
    val inItsTable = actions.wouldRecover(bronze).backfills.flatMap(_.sequence.backfill)
    val backfills = (known ++ inItsTable).distinct.sortBy(_.value).map { id =>
      sequenceOf(among.profile, source, Layer.Bronze, Some(id), secrets)
    }
    val silver = SourceLayer
      .table(source, Layer.Silver)
      .map(_ => sequenceOf(among.profile, source, Layer.Silver, None, secrets))
    (bronze +: backfills) ++ silver
  }

  /** A sequence of a source, with what reads the plans of its batches and lists its files. */
  private def sequenceOf(
      profile: Profile,
      source: Source,
      layer: Layer,
      backfill: Option[BackfillId],
      secrets: SecretResolver
  ): StateRecovery.Of = {
    val connectors = RunCommand.connectors(profile, secrets)
    val reads = Option.when(
      layer == Layer.Bronze && RunCommand.withoutConnector(source, connectors).isEmpty
    )(connectors.bind(source))
    val landed = (layer, backfill, source.connector) match {
      case (Layer.Bronze, None, files: FileConnectorConfig) =>
        Some { () =>
          // A landing zone that is not there, or cannot be listed, lists nothing: the look
          // at the files of a source is not what a recovery fails for.
          try
            new Landing(profile.landing.root).list(files).map { file =>
              ProcessedFiles.Named(
                s"${files.path.value}/${file.name}",
                file.size,
                file.modifiedAt.toEpochMilli
              )
            }
          catch { case NonFatal(_) => Vector.empty[ProcessedFiles.Named] }
        }
      case _ => None
    }
    StateRecovery.Of(source, layer, backfill, reads, landed)
  }

  private def actionsOf(
      profile: Profile,
      database: ControlDatabase,
      spark: SparkSession,
      hooks: FaultHooks
  ): OperatorActions =
    new OperatorActions(
      database,
      spark,
      profile.lake.uri,
      LeaseTiming(profile.leases.ttl),
      profile.retries,
      // The kinds that the configuration was read with.
      ConnectorKind.BuiltIn,
      hooks
    )

  /** A failure of a look, which is no run, said with its class; any other is let through. */
  private def guarded(err: PrintStream)(body: => Int): Int =
    try body
    catch {
      case Failures.Known(classed) =>
        err.println(s"error: ${Text.printable(classed.getMessage)}")
        classed.failure match {
          case FailureClass.Transient | FailureClass.Conflict => Main.Exit.Transient
          case FailureClass.Permanent => Main.Exit.Permanent
          case FailureClass.Data => Main.Exit.DataThreshold
          case FailureClass.Internal => Main.Exit.Internal
        }
    }

  /** Says how the recovery of one sequence ended, and gives its code. */
  private def said(
      recovered: Recovered,
      of: StateRecovery.Of,
      out: PrintStream,
      err: PrintStream
  ): Int = recovered match {
    case Recovered.Well(sequence, what) =>
      out.println(
        s"Nothing of $sequence is to be recovered: ${Text.printable(what)}. Nothing was changed."
      )
      Main.Exit.Ok
    case Recovered.By(sequence, outcome) =>
      outcome match {
        case Outcome.Done(_, message, warnings) =>
          out.println(s"${capitalized(message)}.")
          warnings.foreach(warning => err.println(s"warning: ${Text.printable(warning)}."))
        case Outcome.Skipped(run, holder, until, awaited, compacts, erases) =>
          val why = RunCommand.busy(sequence.value, holder, awaited, compacts, erases)
          out.println(
            s"The run $run of ${of.source.id.value} was skipped: $why until $until, unless it " +
              s"is renewed. Nothing of $sequence was changed; ask again once it has ended " +
              s"(${of.command})."
          )
        case Outcome.Failed(_, _, message) => err.println(s"error: ${Text.printable(message)}")
      }
      OperatorCommand.exitOf(outcome)
  }

  /** The code that the action would end in, by what a look found. */
  private def codeOf(look: Look): Int = look match {
    case _: Look.Well | _: Look.Recoverable => Main.Exit.Ok
    case _: Look.Lost | _: Look.Refused => Main.Exit.Permanent
  }

  /** Says what a dry run found of one sequence. */
  private def wouldSay(would: WouldRecover, of: StateRecovery.Of, out: PrintStream): Unit = {
    val sequence = of.sequence
    would.look match {
      case Look.Well(_, what) =>
        out.println(s"$sequence: nothing to recover. ${capitalized(Text.printable(what))}.")
      case Look.Refused(_, why) =>
        out.println(s"$sequence: not recovered. ${capitalized(Text.printable(why))}.")
      case Look.Lost(_, why, _, _) =>
        out.println(
          s"$sequence: its state is LOST. ${capitalized(Text.printable(why))}. Nothing is " +
            s"deduced: ${of.command} says the ways on, and changes nothing."
        )
      case Look.Recoverable(_, todo) =>
        val taken = todo.taken.fold("the numbers of its batches alone") { case (from, state) =>
          s"its state from the ${from.name}: " +
            state.watermark.fold("no watermark")(_.noSpaces) +
            state.backfill.fold("") { backfill =>
              s", of the backfill of (${backfill.from}, ${backfill.to}], " +
                (if (backfill.complete) "complete" else "not complete")
            }
        }
        out.println(
          s"$sequence: would be recovered. ${capitalized(Text.printable(todo.found))}. It " +
            s"would take $taken, and number its next batch after #${todo.floor}" +
            todo.abandoned.fold("") { case (batch, _) =>
              s"; the batch #$batch, which is planned, would be given up"
            } +
            todo.answered.fold("") { batch =>
              s"; the batch #$batch would stay planned, and its next run would finish it"
            } +
            s" (${of.command})."
        )
    }
    would.files.foreach { files =>
      out.println(
        s"$sequence: the rows of its table name ${counted(files.named.size, "file")}, and " +
          s"this control plane does not have ${files.unrecorded.size} of them as taken: a " +
          "recovery records them, and without it they would be read again. " +
          (if (files.readAgain.isEmpty)
             "Every file of its landing zone is named by a row or recorded."
           else
             s"${counted(files.readAgain.size, "file")} of its landing zone " +
               s"${if (files.readAgain.size == 1) "is" else "are"} named by no row and " +
               "recorded by nothing, and would be read by the next run: files that no batch " +
               "took yet, and those that left no row under a control plane that is gone " +
               "(empty, skipped as not readable, or with every record set apart). The first " +
               "of them: " +
               files.readAgain.take(5).map(file => Text.printable(file.path)).mkString(", ") +
               ".")
      )
    }
    would.backfills.filterNot(_.isInstanceOf[Look.Well]).foreach { backfill =>
      val command = of.copy(backfill = backfill.sequence.backfill).command
      out.println(
        s"$sequence: its table has the backfill ${backfill.sequence}, which is not as this " +
          s"control plane has it, and is recovered on its own ($command)."
      )
    }
  }

  /** The summary of `--all`: how many sequences of each kind, and which are not well. */
  private def summed(
      each: Vector[(StateRecovery.Of, Either[WouldRecover, Recovered])],
      dryRun: Boolean,
      out: PrintStream
  ): Unit = if (each.nonEmpty) {
    def named(of: Seq[StateRecovery.Of]): String =
      if (of.isEmpty) "" else s": ${of.map(_.sequence.value).mkString(", ")}"
    if (dryRun) {
      val looks = each.collect { case (of, Left(would)) => of -> would }
      val well = looks.filter(_._2.look.isInstanceOf[Look.Well]).map(_._1)
      val recoverable = looks.filter(_._2.look.isInstanceOf[Look.Recoverable]).map(_._1)
      val lost = looks.filter(_._2.look.isInstanceOf[Look.Lost]).map(_._1)
      val refused = looks.filter(_._2.look.isInstanceOf[Look.Refused]).map(_._1)
      val backfills = looks.filter { case (of, would) =>
        of.backfill.nonEmpty && !would.look.isInstanceOf[Look.Well]
      }
      val unrecorded = looks.flatMap(_._2.files).map(_.unrecorded.size).sum
      val readAgain = looks.flatMap(_._2.files).map(_.readAgain.size).sum
      out.println(
        s"Of ${counted(looks.size, "sequence")}: ${well.size} with nothing to recover; " +
          s"${recoverable.size} that would be recovered${named(recoverable)}; ${lost.size} " +
          s"whose state is lost${named(lost)}; ${refused.size} not recovered" +
          s"${named(refused)}. ${counted(backfills.size, "backfill")} not as the control " +
          s"plane has ${if (backfills.size == 1) "it" else "them"}${named(backfills.map(_._1))}. " +
          s"${counted(unrecorded, "file")} that rows name and the control plane does not " +
          s"have, which a recovery records; ${counted(readAgain, "file")} of the landing " +
          "zones that the next runs would read."
      )
      out.println(Picture)
    } else {
      val ended = each.collect { case (of, Right(recovered)) => of -> recovered }
      val well = ended.collect { case (of, _: Recovered.Well) => of }
      val done = ended.collect { case (of, Recovered.By(_, _: Outcome.Done)) => of }
      val skipped = ended.collect { case (of, Recovered.By(_, _: Outcome.Skipped)) => of }
      val failed = ended.collect { case (of, Recovered.By(_, _: Outcome.Failed)) => of }
      out.println(
        s"Of ${counted(ended.size, "sequence")}: ${well.size} with nothing to recover; " +
          s"${done.size} recovered${named(done)}; ${skipped.size} skipped for a run that " +
          s"holds the lease${named(skipped)}; ${failed.size} not recovered${named(failed)}."
      )
    }
  }

  private def counted(count: Int, what: String): String =
    if (count == 1) s"1 $what" else s"$count ${what}s"

  private def capitalized(text: String): String = text.take(1).toUpperCase + text.drop(1)
}
