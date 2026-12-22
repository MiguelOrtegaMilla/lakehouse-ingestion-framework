package lakehouse.ingestion.cli

import java.io.PrintStream
import java.net.URI
import java.nio.file.{Files, Path, Paths}

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control.{FailureClass, Layer, LeaseTiming, RunId}
import lakehouse.ingestion.engine.{FaultHooks, IngestionService}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.connector.ConnectorRegistry
import lakehouse.ingestion.engine.delta.TableShape
import lakehouse.ingestion.engine.control.DatabaseFailure
import lakehouse.ingestion.engine.files.{FileSourceConnector, Landing}
import lakehouse.ingestion.engine.jdbc.JdbcSourceConnector
import lakehouse.ingestion.engine.silver.{MaskKey, SilverSequence}
import lakehouse.ingestion.logstore.StartupRefusedException

/**
 * The command `run`: the runs of one source into a layer, as an orchestrator starts it (a
 * process runs one source, into one layer). What it stands on, and what is refused before
 * anything costly is started, is `SourceCommand`'s, with nothing done for a source that is
 * disabled (0). Then the runs: one, and the next while the batch that it committed says that
 * there is more, up to `--max-batches` and until a signal asks it to stop (`runs`). The code is
 * that of the last run (`exitOf`, discovery §14.1).
 *
 *  - '''Into Bronze''', which is what `run` is where no layer is said: with the connector of
 *    the source and the landing zone.
 *  - '''Into Silver''' (`--layer silver`, ADR-0028 §1): of what Bronze has of the source, so
 *    with no connector and no landing zone. Before anything else, the source must have a table
 *    of Silver, and the key of its masks is read (§11): a key that cannot be read, or that is
 *    too short, ends the command (4) by the name of its reference, with nothing opened and no
 *    run recorded.
 *
 * A run that failed with what nothing classified ends in 70, as `internal` (ADR-0022 §3). An
 * exception that nothing classified outside a run is let through, after the session and the
 * control plane are closed, and `Main` ends the process in 70.
 */
object RunCommand {

  /**
   * The connectors of the application: the one place where a kind of source is added to it
   * (RNF-04).
   */
  def connectors(profile: Profile, secrets: SecretResolver): ConnectorRegistry =
    ConnectorRegistry(
      new FileSourceConnector(new Landing(profile.landing.root)),
      new JdbcSourceConnector(secrets)
    )

  def run(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      layer: Layer,
      maxBatches: Option[Int] = None,
      stop: Stop = Stop.Never,
      hooks: FaultHooks = FaultHooks.Off,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits
  ): Int = {
    def service(ready: SourceCommand.Ready): IngestionService =
      serviceOf(ready, secrets, hooks, err)
    val limits = Chain.Limits(maxBatches, stop)
    layer match {
      case Layer.Bronze =>
        SourceCommand(
          profilePath,
          sourcesPath,
          id,
          secrets,
          out,
          err,
          reads = true,
          operator = false,
          done = "run",
          waits = waits
        ) { ready =>
          val runsOf = service(ready)
          runs(ready.source.id, OfTheSource, limits, out, err) { horizon =>
            runsOf.run(ready.source, ready.config, horizon)
          }
        }
      case Layer.Silver =>
        SourceCommand.prepared[Option[MaskKey]](
          profilePath,
          sourcesPath,
          id,
          secrets,
          out,
          err,
          reads = false,
          operator = false,
          done = "run",
          waits = waits,
          before = (profile, source) => keyOf(profile, source, secrets)
        ) { (ready, key) =>
          val runsOf = service(ready)
          val sequence =
            SilverSequence.of(
              ready.source,
              Configuration.writingTheSilverOf(ready.source, ready.sources),
              key,
              ready.spark,
              ready.profile.lake.uri,
              ready.database,
              ready.profile.silver
            )
          runs(ready.source.id, OfBronze, limits, out, err) { horizon =>
            runsOf.run(sequence, ready.config, horizon)
          }
        }
    }
  }

  /**
   * The service that runs the source of a command, with the connectors of the application.
   *
   * @param err the error output of the command, for what a run warns whoever started it of in
   *   a table that it writes to: once for the invocation (`SaidOnce`)
   */
  private[cli] def serviceOf(
      ready: SourceCommand.Ready,
      secrets: SecretResolver,
      hooks: FaultHooks,
      err: PrintStream
  ): IngestionService = new IngestionService(
    ready.database,
    connectors(ready.profile, secrets),
    ready.spark,
    ready.profile.lake.uri,
    LeaseTiming(ready.profile.leases.ttl),
    ready.profile.retries,
    hooks = hooks,
    warnings = new SaidOnce(err)
  )

  /**
   * What a run into Silver asks before anything else (ADR-0028 §1, §11): that its source has a
   * table of Silver, and the key of its masks, where it has a column under `hmac`.
   *
   * @return the key, none for a source that masks with none; or why the command is refused,
   *   by the name of a field and of a reference, with nothing of a secret in it
   */
  private[cli] def keyOf(
      profile: Profile,
      source: Source,
      secrets: SecretResolver
  ): Either[Seq[String], Option[MaskKey]] =
    if (source.targets.silver.isEmpty)
      Left(
        Seq(
          s"the source ${source.id.value} has no table of Silver (targets.silver): there is " +
            "no Silver of it to run"
        )
      )
    else MaskKey.of(source, profile.masks, secrets).left.map(Seq(_))

  /**
   * Why a source cannot be run by an application with these connectors, if it has none for the
   * kind of the source: a kind whose configuration is read, and whose connector was not
   * registered (`connectors`).
   */
  def withoutConnector(source: Source, registry: ConnectorRegistry): Option[String] =
    Option.when(!registry.kinds.exists(_.name == source.connector.kind))(
      s"the source ${source.id.value} is of kind '${source.connector.kind}', and this version " +
        "of the application has no connector for it: it has " +
        registry.kinds.map(kind => s"'${kind.name}'").mkString(", ")
    )

  /**
   * A coordination database that was not reached may be reached the next time (3), when it is
   * all that is wrong. Anything else that the guard finds is in the configuration of the
   * process, or in the database, and running again does not mend it (4).
   */
  def exitOfRefusal(refused: StartupRefusedException): Int =
    if (refused.problems.size == 1 && refused.coordinationFailure.exists(DatabaseFailure.mayPass))
      Main.Exit.Transient
    else Main.Exit.Permanent

  /**
   * The roots of a profile that are not there. Only a root on a local disk is looked at here:
   * a lake on object storage is the startup guard's to try, and a landing zone there is
   * refused when it is listed (E2).
   */
  def missingRoots(profile: Profile, landing: Boolean = true): Seq[String] =
    (Seq("lake.uri" -> profile.lake.uri) ++
      Option.when(landing)("landing.root" -> profile.landing.root)).collect {
      case (field, root) if root.isLocal && !Files.isDirectory(Paths.get(URI.create(root.value))) =>
        s"the root of $field, ${root.value}, is not a directory: it is not there, or is not a " +
          "directory. The engine does not make it, since a root that is missing is more often " +
          "a disk that is not mounted: make it once, by hand"
    }

  /**
   * The runs of an invocation (`Chain`): one, and another after it for as long as the batch that
   * it committed says that the source has more, within the horizon of the first plan of the
   * invocation, each said as it ends.
   */
  private def runs(
      source: SourceId,
      has: String,
      limits: Chain.Limits,
      out: PrintStream,
      err: PrintStream
  )(run: Option[io.circe.Json] => Outcome): Int =
    Chain(
      limits,
      Chain.Words(
        invocation = s"The invocation of ${source.value}",
        batch = "batch",
        batches = "batches",
        more = s"and $has has more.",
        afterAnother = "after a batch that a run before this invocation left: whether " +
          s"$has has more is for the next invocation to plan."
      ),
      out,
      err
    ) { outcome =>
      val (stream, line) = report(source, outcome)
      (if (stream == Stream.Out) out else err).println(line)
    }(run)

  // What a run reads, as its invocation says that there is more of it.
  private val OfTheSource = "the source"
  private val OfBronze = "Bronze"

  /**
   * Why a lease is not a run's to take: a run holds it, or nobody does and a compaction waits
   * for it, at its last attempt, which keeps it from every other run (ADR-0033 §1); or an
   * erasure does either, of the lease of a sequence that writes one of its tables (ADR-0035).
   * A compaction that holds it, or waits for it, is said to be one, with its table, and an
   * erasure to be one: neither is a run that ingests the source, and whoever reads the line
   * need not look the run up to learn why the source is paused.
   *
   * @param of what the lease is of, as a line says it
   * @param compacts the table that `holder` compacts, where it is a compaction
   * @param erases whether `holder` is an erasure
   */
  def busy(
      of: String,
      holder: RunId,
      awaited: Boolean,
      compacts: Option[RelativePath] = None,
      erases: Boolean = false
  ): String = {
    // A run that waits for a lease is a compaction, whether or not its table is known, or an
    // erasure.
    val compaction = compacts
      .map(table => s"a compaction of $table, ")
      .orElse(Option.when(erases)("an erasure, "))
      .getOrElse(if (awaited) "a compaction, " else "")
    s"${compaction}the run $holder${if (compaction.isEmpty) "" else ","} " +
      s"${if (awaited) "waits for" else "holds"} the lease of $of"
  }

  /** The code of a run, by how it ended (discovery §14.1). */
  def exitOf(outcome: Outcome): Int = outcome match {
    case _: Outcome.NothingNew | _: Outcome.Ingested | _: Outcome.RolledForward => Main.Exit.Ok
    // What the source says to do with a file that cannot be read (ADR-0023 §5).
    case _: Outcome.FilesSkipped => Main.Exit.Ok
    // A reconciliation that a run left planned is not a run into Silver's to read (ADR-0028 §8).
    case _: Outcome.LeftToItsKind => Main.Exit.Ok
    case _: Outcome.Skipped => Main.Exit.SkippedLocked
    case _: Outcome.GivenUp => Main.Exit.Transient
    case Outcome.Failed(_, failure, _) =>
      failure match {
        case FailureClass.Transient | FailureClass.Conflict => Main.Exit.Transient
        case FailureClass.Permanent => Main.Exit.Permanent
        case FailureClass.Data => Main.Exit.DataThreshold
        case FailureClass.Internal => Main.Exit.Internal
      }
  }

  sealed private[cli] trait Stream
  private[cli] object Stream {
    case object Out extends Stream
    case object Err extends Stream
  }

  /** One line for a run, and whether it is said as what the command did or as an error. */
  private[cli] def report(source: SourceId, outcome: Outcome): (Stream, String) = {
    val run = s"The run ${outcome.run} of ${source.value}"
    outcome match {
      case Outcome.NothingNew(_) =>
        Stream.Out -> s"$run found nothing new, and ended well with no batch."
      case Outcome.Ingested(_, batch, outputs, counts, _, changed) =>
        // A count that the run did not make is not zero: a batch that another writer of its
        // sequence wrote, or whose commit does not say its rows, has rows that nobody here
        // counted, and the control plane records the count as not known.
        def counted(count: Option[Long]): String = count.fold("an unknown number")(_.toString)
        Stream.Out -> (s"$run committed the batch $batch: " +
          s"${counts.rowsRead.fold("an unknown number of")(_.toString)} rows read, " +
          s"${counted(counts.rowsWritten)} written, " +
          s"${counted(counts.rowsRejected)} rejected${written(outputs)}.${changedOf(changed)}")
      case Outcome.RolledForward(_, batch, outputs, _) =>
        Stream.Out -> (s"$run committed the batch $batch, which a run before it had written " +
          s"and not committed: nothing was read${written(outputs)}.")
      case Outcome.Skipped(_, holder, until, awaited, compacts, erases) =>
        val why = busy("the source", holder, awaited, compacts, erases)
        Stream.Out -> (s"$run was skipped: $why, " +
          s"until $until at the latest. Nothing was read or written.")
      case Outcome.GivenUp(_, batch, reason) =>
        Stream.Err -> (s"error: $run gave up the batch $batch: ${Text.printable(reason)}. The " +
          "next run plans " +
          "anew.")
      case Outcome.FilesSkipped(_, batch, skipped) =>
        Stream.Err -> skippedLines(run, s"the batch $batch", skipped)
      // On the error output, as what is to be looked at: the run that left the batch did not
      // do what it was started for.
      case Outcome.LeftToItsKind(_, batch, reason) =>
        Stream.Err -> (s"warning: $run gave up the batch $batch, with nothing of it written, " +
          s"and ended well: ${Text.printable(reason)}. The next run plans anew.")
      case Outcome.Failed(_, failure, message) =>
        Stream.Err -> s"error: $run failed ($failure): ${Text.printable(message)}"
    }
  }

  /**
   * A warning for each file that a run skipped, and what became of its batch: the lines of a run
   * that did what its source says, on the error output, where what needs to be looked at is.
   */
  private[cli] def skippedLines(
      run: String,
      batch: String,
      skipped: Seq[lakehouse.ingestion.engine.connector.UnreadableFilesException.Unreadable]
  ): String =
    (skipped.map(one => s"warning: $run skipped '${one.item}', which cannot be read: ${one.why}") :+
      (s"$run gave up $batch, and recorded ${if (skipped.size == 1) "its file"
        else s"those ${skipped.size} files"} " +
        "as FAILED, as the source says (connector.on_unreadable_file: skip). The next run plans " +
        "without them.")).mkString("\n")

  /**
   * What the batch did to its table beyond its rows, after the rest of its line: what its source
   * changed of the schema, as the commit of the rows records it, and type widening, where its
   * write turned it on, which changes the protocol of the table (ADR-0025 §11); change data
   * turned on for a table of Bronze; and the partitioning that the rebuild of a table of Silver
   * that one source writes gave it, writing every row of it again, which an operator is to see
   * with no log opened (ADR-0028 §9). Names and types alone, each with nothing in it that ends
   * the line (`SchemaChange.summary`).
   */
  private[cli] def changedOf(changed: Outcome.TableChanged): String = {
    val ofItsSource =
      (Option.when(!changed.schema.isEmpty)(changed.schema.summary) ++
        Option.when(changed.typeWideningTurnedOn)("type widening turned on for the table")).toSeq
    (if (ofItsSource.isEmpty) ""
     else ofItsSource.mkString(" What its source changed of the table: ", "; ", ".")) +
      // Not of what the source changed: the table is read by its versions from here on.
      (if (changed.changeDataTurnedOn)
         " Change data was turned on for the table, which the Silver of its source reads it by."
       else "") +
      changed.repartitioned.fold("") { by =>
        s" The table was partitioned by ${TableShape.partitioning(by.to)} in place of " +
          s"${TableShape.partitioning(by.from)}, in a commit of its own that wrote every row of " +
          "it again."
      }
  }

  /** The tables that a batch was written to, each at its version, as a line ends with them. */
  private[cli] def written(outputs: Seq[lakehouse.ingestion.core.control.BatchOutput]): String =
    if (outputs.isEmpty) ", into no table"
    else
      outputs
        .map(output => s"${output.table}${output.version.fold("")(v => s" at version $v")}")
        .mkString(", into ", " and ", "")
}
