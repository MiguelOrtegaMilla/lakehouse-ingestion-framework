package lakehouse.ingestion.cli

import java.io.{FileNotFoundException, PrintStream}
import java.nio.file.Path
import java.sql.SQLException
import java.util.Locale

import scala.concurrent.duration.FiniteDuration
import scala.util.Using

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control.{FailureClass, LeaseKey, OperatorRequest, Quarantine}
import lakehouse.ingestion.engine.Failures
import lakehouse.ingestion.engine.control.EpochAlignment.{Aligned, Fate}
import lakehouse.ingestion.engine.control.{
  ControlDatabase,
  DatabaseFailure,
  EpochAlignment,
  LogStoreSettings
}
import lakehouse.ingestion.engine.delta.{Lake, LoggedSchema}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.logstore.coordination.{
  CoordinationSettings,
  MaintenanceRequest,
  PostgresRegistryMaintenance
}
import lakehouse.ingestion.logstore.{
  MaintenanceRefusedException,
  TableBeingWrittenException,
  TableMaintenance,
  TempFate
}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path => HadoopPath}

/**
 * `maintain-table`: what an operator does to a table of the lake that the LogStore refuses, or
 * whose temporary files are to be cleaned (ADR-0004 §3.5, §3.8; `TableMaintenance`).
 *
 * It acts on a table, not on a source: it takes no lease and is no run (ADR-0021 is of sources),
 * and its writers are to be stopped first, which the operations need not for their safety
 * (P2a.11) and the runbook asks for. It connects to the coordination database of the profile as
 * the role of maintenance, whose password, as that of the migrator, is in no profile: the command
 * is told where it is. Each operation is recorded in the maintenance log with who asked for it
 * and why (`delta_coordination.maintenance_log`).
 *
 * No Spark is started. The table is named by its location, as the error of a run names it, and
 * must be in the lake of the profile, as every table that the engine writes to (`Lake.confine`).
 */
private[cli] object MaintainTableCommand {

  /** An operation on a table, as the command line names it. */
  sealed abstract class Operation(val name: String)

  object Operation {
    case object Adopt extends Operation("adopt")
    case object Readopt extends Operation("readopt")
    case object Reset extends Operation("reset")
    case object CollectTemps extends Operation("collect-temps")

    val All: Seq[Operation] = Seq(Adopt, Readopt, Reset, CollectTemps)

    def of(name: String): Option[Operation] = All.find(_.name == name)
  }

  /** The operation that is of the leases of the control plane, and of no table. */
  val AlignEpochs = "align-epochs"

  /** Every operation, as it is typed. */
  val Names: Seq[String] = Operation.All.map(_.name) :+ AlignEpochs

  private val HadoopPrefix = "spark.hadoop."

  /**
   * The profile is validated whole and the password looked for before a connection is opened,
   * as `migrate` does them; then the table is confined to the lake, and the operation made.
   *
   * @param user the role of maintenance
   * @param password where its password is
   * @param environment how the LogStore looks a variable up, for a password of `env:`
   */
  def run(
      operation: Operation,
      profilePath: Path,
      table: TableLocation,
      user: SqlIdentifier,
      password: SecretRef,
      request: OperatorRequest,
      secrets: SecretResolver,
      environment: String => Option[String],
      out: PrintStream,
      err: PrintStream
  ): Int =
    ConfigLoader.loadProfile(profilePath) match {
      case Left(errors) =>
        errors.toChain.toVector.foreach(error => err.println(error.message))
        err.println("The profile is not valid, and nothing was done.")
        Main.Exit.Permanent

      case Right(Loaded(profile, warnings)) =>
        warnings.foreach(warning => err.println(s"warning: ${warning.message}"))
        secrets.resolve(password) match {
          case Left(problem) =>
            err.println(s"error: --password $problem")
            Main.Exit.Permanent
          case Right(_) =>
            val coordination = profile.databases.coordination.copy(user = user, password = password)
            maintained(operation, profile, coordination, table, request, environment, out, err)
        }
    }

  private def maintained(
      operation: Operation,
      profile: Profile,
      coordination: DatabaseConnection,
      table: TableLocation,
      request: OperatorRequest,
      environment: String => Option[String],
      out: PrintStream,
      err: PrintStream
  ): Int = {
    val hadoop = hadoopOf(profile)
    val asked = MaintenanceRequest(request.requestedBy, request.reason)
    try {
      val lake = new Lake(profile.lake.uri, hadoop)
      lake.confine(table)
      val settings = settingsOf(coordination, profile.logStore.claimIdle)
      Using.resource(new PostgresRegistryMaintenance(settings, environment)) { registry =>
        val maintenance = new TableMaintenance(registry)
        val path = new HadoopPath(table.uri)
        val fs = path.getFileSystem(hadoop)
        operation match {
          case Operation.Adopt =>
            notTheEngines(lake, table, path, hadoop).foreach { why =>
              throw new MaintenanceRefusedException(why)
            }
            val id = maintenance.firstCommitId(path, fs)
            val adopted = maintenance.adopt(path, fs, id, asked)
            out.println(
              s"${adopted.table} was adopted at version ${adopted.version}, " +
                id.fold("with no id: its first commit is not in its log, or says none")(id =>
                  s"with the id $id"
                ) + ". It is written through the LogStore from the next version on."
            )
          case Operation.Readopt =>
            val readopted = maintenance.readopt(path, fs, None, asked)
            val removed = readopted.removed.removedEntries.map(_.version)
            out.println(
              s"${readopted.table} was adopted again at version ${readopted.version}" +
                readopted.removed.clearedTaint.fold("; it was not tainted")(why =>
                  s"; its taint was cleared: $why"
                ) +
                (if (removed.isEmpty) "; its registry and its log agreed"
                 else
                   s"; the entries that its log contradicts were removed: " +
                     (if (removed.size == 1) "version " else "versions ") +
                     removed.mkString(", ")) +
                ". It is written from the next version on."
            )
          case Operation.Reset =>
            maintenance.reset(path, fs, asked)
            out.println(
              s"The registry of the table at ${table.uri} was reset: a table can be created " +
                "at its path again."
            )
          case Operation.CollectTemps =>
            val fates = maintenance.collectTemps(path, fs, asked)
            val (removed, kept) = fates.partition(_._2.removed)
            out.println(
              s"${removed.size} temporary files of the table at ${table.uri} were removed, " +
                s"and ${kept.size} kept."
            )
            kept.toSeq.sortBy(_._1).foreach { case (name, fate) =>
              err.println(s"warning: $name was kept: ${keptBecause(fate)}.")
            }
        }
        out.println(
          s"It is recorded in the maintenance log, as asked by ${request.requestedBy}: " +
            s"${request.reason}"
        )
        Main.Exit.Ok
      }
    } catch {
      case writing: TableBeingWrittenException =>
        err.println(s"error: ${writing.getMessage}. Nothing was changed")
        Main.Exit.Transient
      case refused: MaintenanceRefusedException =>
        err.println(s"error: ${refused.getMessage}. Nothing was changed")
        Main.Exit.Permanent
      // The lake, and the coordination database by its SQLState, as for a run (ADR-0022 §2).
      // What is said is not the classifier's message, which speaks of a run: the lake's own,
      // and what the database said, which a pool of connections wraps in what it says itself.
      case failure @ Failures.Known(classed) =>
        val said = failure match {
          case lake: RunFailedException => lake.getMessage
          case database =>
            s"the coordination database, as ${coordination.user}: " +
              DatabaseFailure.said(database)
        }
        err.println(s"error: $said")
        exitOf(classed.failure)
    }
  }

  /**
   * Why a table is not adopted, if it is not one that the engine can write: a table that is
   * adopted is written by the engine from then on, and a table of a source without the columns
   * that the engine adds to every row takes no batch, which its run is told by Delta, with
   * neither the columns nor a way on. So the schema of the table is looked at first, in its log
   * and with no session (`LoggedSchema`), and the columns that it lacks are named.
   *
   * Which columns, is by where the table is in the lake: those of a quarantine under the
   * directory of the quarantines, and those that every row of Bronze and of Silver has
   * anywhere else. A table under the directory of the stagings is given its columns anew by
   * each batch, and is not looked at. A path with no table is left for the adoption to refuse.
   */
  private def notTheEngines(
      lake: Lake,
      table: TableLocation,
      path: HadoopPath,
      hadoop: Configuration
  ): Option[String] = {
    val asked = lake.directoryOf(table) match {
      case RelativePath.Staging => None
      case RelativePath.Quarantine => Some(Quarantine.Columns -> "a quarantine")
      case _ => Some(EngineColumns.OfEveryTable -> "a table of a source")
    }
    def caseAside(name: String): String = name.toLowerCase(Locale.ROOT)
    asked.flatMap { case (columns, ofWhat) =>
      val found =
        try Some(LoggedSchema.columns(path, hadoop))
        catch { case _: FileNotFoundException => None }
      found.flatMap {
        case Left(unread) =>
          Some(
            s"${table.uri} is not adopted: its columns could not be looked at, since $unread. " +
              s"The engine adds columns of its own to every row of $ofWhat " +
              s"(${columns.mkString(", ")}), and a table is adopted once it is seen to have them"
          )
        case Right(has) =>
          val there = has.map(caseAside).toSet
          val lacking = columns.filterNot(column => there(caseAside(column)))
          Option.when(lacking.nonEmpty)(
            s"${table.uri} is not adopted: it lacks " +
              (if (lacking.size == 1) "the column " else "the columns ") +
              s"${lacking.mkString(", ")}, which the engine adds to every row of $ofWhat. It " +
              "is not a table that the engine made, and no run could write it: an adoption " +
              "gives a table to the engine, which writes it from then on. A table that " +
              "somebody else made stays theirs, and the source is given a table of its own"
          )
      }
    }
  }

  /** The code of a failure of the command, by its class (discovery §14.1). */
  /**
   * Raises the epochs of the leases of the control plane to those that the coordination store
   * has in force (ADR-0036; `EpochAlignment`): of the lease of one key, or of every key that
   * the store has an epoch of. It connects to the coordination database as the role of
   * maintenance, and to the control plane as the profile says, as a run does.
   *
   * Each key is said as it is dealt with: what was done before a failure is on the output.
   *
   * @return 0, if every lease that was below the epoch in force was raised; 3, if one of them
   *   is held, and was left as it is
   */
  def alignEpochs(
      profilePath: Path,
      only: Option[LeaseKey],
      user: SqlIdentifier,
      password: SecretRef,
      request: OperatorRequest,
      secrets: SecretResolver,
      environment: String => Option[String],
      out: PrintStream,
      err: PrintStream
  ): Int =
    ConfigLoader.loadProfile(profilePath) match {
      case Left(errors) =>
        errors.toChain.toVector.foreach(error => err.println(error.message))
        err.println("The profile is not valid, and nothing was done.")
        Main.Exit.Permanent

      case Right(Loaded(profile, warnings)) =>
        warnings.foreach(warning => err.println(s"warning: ${warning.message}"))
        secrets.resolve(password) match {
          case Left(problem) =>
            err.println(s"error: --password $problem")
            Main.Exit.Permanent
          case Right(_) =>
            ControlDatabase.open(profile.databases.control, secrets) match {
              case Left(failure) =>
                err.println(s"error: ${Text.printable(failure.message)}")
                err.println("Nothing was changed.")
                failure match {
                  case _: DatabaseFailure.Unreachable => Main.Exit.Transient
                  case _: DatabaseFailure.Refused => Main.Exit.Permanent
                }
              case Right(control) =>
                val coordination =
                  profile.databases.coordination.copy(user = user, password = password)
                try aligned(profile, control, coordination, only, request, environment, out, err)
                finally control.close()
            }
        }
    }

  private def aligned(
      profile: Profile,
      control: ControlDatabase,
      coordination: DatabaseConnection,
      only: Option[LeaseKey],
      request: OperatorRequest,
      environment: String => Option[String],
      out: PrintStream,
      err: PrintStream
  ): Int = {
    val asked = MaintenanceRequest(request.requestedBy, request.reason)
    try {
      val settings = settingsOf(coordination, profile.logStore.claimIdle)
      val done = Using.resource(new PostgresRegistryMaintenance(settings, environment)) { store =>
        EpochAlignment.align(control, store, asked, only) { case Aligned(inForce, fate) =>
          val key = Text.printable(inForce.key)
          fate match {
            case Fate.Raised(from) =>
              out.println(
                s"$key: its lease was at the epoch $from, and is at ${inForce.epoch}, the " +
                  "one that the coordination store has in force. The next run that takes " +
                  s"it takes ${inForce.epoch + 1}."
              )
            case Fate.AlreadyThere(at) =>
              out.println(
                s"$key: its lease is at the epoch $at, and the coordination store has " +
                  s"${inForce.epoch} in force. Nothing to raise."
              )
            case Fate.Held(by) =>
              err.println(
                s"error: $key: its lease is held by the run ${by.run} of ${by.instance} " +
                  s"until ${by.expiresAt}, and was left at its epoch. The coordination " +
                  s"store has ${inForce.epoch} in force."
              )
            case Fate.OfNoLease(why) =>
              err.println(
                s"warning: $key, which the coordination store has the epoch " +
                  s"${inForce.epoch} of, is the key of no lease of this application ($why). " +
                  "Nothing was done about it."
              )
          }
        }
      }
      val raised = done.count(_.fate.isInstanceOf[Fate.Raised])
      val held = done.count(_.fate.isInstanceOf[Fate.Held])
      if (done.isEmpty)
        out.println(
          only.fold("The coordination store has no epoch in force.")(key =>
            s"The coordination store has no epoch in force for $key: no run that takes " +
              "its lease is refused for one."
          ) + " Nothing was changed."
        )
      else if (raised == 0) out.println("No lease was raised, and nothing was changed.")
      else
        out.println(
          (if (raised == 1) "The lease that was raised is"
           else s"The $raised leases that were raised are") +
            s" recorded in the maintenance log, as asked by ${request.requestedBy}: " +
            request.reason
        )
      if (held == 0) Main.Exit.Ok
      else {
        err.println(
          (if (held == 1) "error: 1 lease is held" else s"error: $held leases are held") +
            ", and a lease that is held is not raised. Run this again once the runs that " +
            "hold them have ended, or their leases have run out."
        )
        Main.Exit.Transient
      }
    } catch {
      // As for a table: the coordination database by its SQLState, and the control plane too,
      // which says what it says of a run while its schemas are migrated.
      case failure @ Failures.Known(classed) =>
        val said = failure match {
          case stopped: RunFailedException => stopped.getMessage
          case database: SQLException =>
            s"the control plane, as ${profile.databases.control.user}: " +
              DatabaseFailure.said(database)
          case database =>
            s"the coordination database, as ${coordination.user}: " +
              DatabaseFailure.said(database)
        }
        err.println(s"error: ${Text.printable(said)}")
        err.println(
          "What is said above this of a key was done, and nothing else. Run this again: a " +
            "lease that is at the epoch in force is left as it is."
        )
        exitOf(classed.failure)
    }
  }

  private[cli] def exitOf(failure: FailureClass): Int = failure match {
    case FailureClass.Transient | FailureClass.Conflict => Main.Exit.Transient
    case FailureClass.Permanent => Main.Exit.Permanent
    case FailureClass.Data => Main.Exit.DataThreshold
    case FailureClass.Internal => Main.Exit.Internal
  }

  private def keptBecause(fate: TempFate): String = fate match {
    case TempFate.KeptUnfinished => "its commit is taken and not published yet"
    case TempFate.KeptOnlyCopy =>
      "it is the only copy of a commit that is not in the log, for somebody to look at"
    case TempFate.KeptRecent => "it is too young to tell from the file of a writer at work"
    case removed => removed.name
  }

  /**
   * How the LogStore reaches the coordination database: as its own settings say it. Maintenance
   * claims no version: what `claimIdle` bounds is never one of its transactions.
   */
  private def settingsOf(
      coordination: DatabaseConnection,
      claimIdle: FiniteDuration
  ): CoordinationSettings = {
    val written = LogStoreSettings.hadoop(coordination, claimIdle)
    CoordinationSettings
      .from((key: String) => written.get(key))
      .fold(
        problems =>
          throw new IllegalStateException(
            s"the coordination database of the profile is no setting of the LogStore: " +
              problems.mkString("; ")
          ),
        settings => settings
      )
  }

  /** The Hadoop configuration that a session of the profile gives its file systems. */
  private def hadoopOf(profile: Profile): Configuration = {
    val conf = new Configuration()
    profile.spark.settings.foreach { case (key, value) =>
      if (key.startsWith(HadoopPrefix)) conf.set(key.stripPrefix(HadoopPrefix), value)
    }
    conf
  }
}
