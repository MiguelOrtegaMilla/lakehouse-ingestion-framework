package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Path

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.engine.LogContext
import lakehouse.ingestion.engine.control.{ControlDatabase, DatabaseFailure}
import lakehouse.ingestion.logstore.{StartupGuard, StartupRefusedException}
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession

/**
 * What a command on one source stands on, as `run` and an operator's action each need it: the
 * configuration, the source, the control plane, a session of Spark on the coordinated LogStore.
 * What can be refused is refused before anything costly is started, the cheapest first, and each
 * refusal ends in the code that says what to do with it (discovery §14.1):
 *
 *  1. the whole configuration, validated as `validate` does (4);
 *  1. the source, which must be in it (4). One that is disabled is a pause that somebody chose:
 *     `run` ends well with nothing opened (0), and an operator may act on it, which is how a
 *     source is mended while it is paused;
 *  1. what the command asks before anything else, if it asks: a run into Silver, the table of
 *     Silver of its source and the key of its masks (4, `prepared`);
 *  1. for a command that reads the source, a connector for its kind in this application (4);
 *  1. the roots that the command needs, which must be there: the engine makes none, since a root
 *     that is missing is more often a disk that is not mounted (4). The lake for every command;
 *     the landing zone for one that reads the source;
 *  1. the time zone of the JVM, which is set to UTC before a database is connected to or a
 *     session is made, and which only a JVM that cannot be set so is refused for (4);
 *  1. the control plane, reached and at its version: not reached (3), or refused (4);
 *  1. the session of Spark, with no setting from outside the profile that a profile would be
 *     refused for (4), and the startup guard of the LogStore: a coordination database that is
 *     not reached (3), anything else (4).
 *
 * The session and the control plane are closed however the command ends. An exception that
 * nothing classified is let through after that.
 */
private[cli] object SourceCommand {

  /**
   * What a command has, once nothing was refused.
   *
   * @param sources every source of the configuration, disabled ones among them, the source of
   *   the command too
   */
  final case class Ready(
      profile: Profile,
      source: Source,
      config: ConfigVersion,
      database: ControlDatabase,
      spark: SparkSession,
      sources: Vector[Source]
  )

  /**
   * What a command that acts on several sources has for one of them, once nothing was refused
   * (`several`): the source by its id, which the configuration may not have.
   *
   * @param sources every source of the configuration, disabled ones among them
   */
  final case class Among(
      profile: Profile,
      id: SourceId,
      database: ControlDatabase,
      spark: SparkSession,
      sources: Vector[Source]
  ) {

    /** The source as the configuration has it; none, for one that it does not have. */
    def source: Option[Source] = sources.find(_.id == id)
  }

  /**
   * @param reads whether the command reads the source. It needs the connector of the source and
   *   the landing zone
   * @param operator whether the command is an operator's action, which acts on a source that is
   *   disabled; `run` does nothing with one
   * @param done what the command would have done, as a refusal says that it did not: "run",
   *   "changed"
   * @param waits the waits of the LogStore that the session is given (`RunSession.engine`): none,
   *   but in a launcher of the tests
   */
  def apply(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      reads: Boolean,
      operator: Boolean,
      done: String,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits
  )(body: Ready => Int): Int =
    prepared[Unit](
      profilePath,
      sourcesPath,
      id,
      secrets,
      out,
      err,
      reads,
      operator,
      done,
      waits,
      before = (_, _) => Right(())
    )((ready, _) => body(ready))

  /**
   * A command that asks something of its own before anything else is asked, once its
   * configuration is valid and its source is known: before a root is looked at, the zone of the
   * JVM is set, a database is connected to or a session is made.
   *
   * @param before what it asks, of the profile and the source: what the command goes on with,
   *   or each reason why it is refused (4), with nothing opened and no run recorded
   */
  def prepared[P](
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      reads: Boolean,
      operator: Boolean,
      done: String,
      waits: RunSession.LogStoreWaits,
      before: (Profile, Source) => Either[Seq[String], P]
  )(body: (Ready, P) => Int): Int = {
    val nothing = s"Nothing was $done."
    ConfigLoader.load(profilePath, sourcesPath) match {
      case Left(errors) =>
        errors.toChain.toVector.foreach(error => err.println(error.message))
        err.println(s"The configuration is not valid, and nothing was $done.")
        Main.Exit.Permanent

      case Right(Loaded(configuration, warnings)) =>
        warnings.foreach(warning => err.println(s"warning: ${warning.message}"))
        val profile = configuration.profile
        configuration.sources.find(_.id == id) match {
          case None =>
            err.println(
              s"error: there is no source ${id.value} in $sourcesPath, and nothing was $done. " +
                s"The sources are: ${configuration.sources.map(_.id.value).sorted.mkString(", ")}"
            )
            Main.Exit.Permanent

          case Some(source) if !operator && !source.enabled =>
            out.println(
              s"The source ${id.value} is disabled (enabled: false), and was not run: nothing " +
                "was opened, read or recorded. Set enabled to true to run it again."
            )
            Main.Exit.Ok

          // What it logs from here on is of the source, and of a run once it has one.
          case Some(source) =>
            LogContext.ofSource(source.id)(before(profile, source) match {
              case Left(problems) =>
                problems.foreach(problem => err.println(s"error: ${Text.printable(problem)}"))
                err.println(nothing)
                Main.Exit.Permanent
              case Right(asked) =>
                val refused =
                  Option
                    .when(reads)(
                      RunCommand.withoutConnector(source, RunCommand.connectors(profile, secrets))
                    )
                    .flatten
                    .toSeq ++ RunCommand.missingRoots(profile, landing = reads) ++
                    LocalDirectories.refused() ++
                    // Before a database is connected to: a connection takes the zone of the JVM.
                    RunSession.jvmToUtc().left.toSeq
                if (refused.nonEmpty) {
                  refused.foreach(problem => err.println(s"error: $problem"))
                  err.println(nothing)
                  Main.Exit.Permanent
                } else
                  ControlDatabase.open(profile.databases.control, secrets) match {
                    case Left(failure) =>
                      err.println(s"error: ${Text.printable(failure.message)}")
                      err.println(nothing)
                      failure match {
                        case _: DatabaseFailure.Unreachable => Main.Exit.Transient
                        case _: DatabaseFailure.Refused => Main.Exit.Permanent
                      }
                    case Right(database) =>
                      try
                        withSession(profile, source.id, err, nothing, waits) { spark =>
                          val ready = Ready(
                            profile,
                            source,
                            ConfigVersion.of(profile, source),
                            database,
                            spark,
                            configuration.sources
                          )
                          body(ready, asked)
                        }
                      finally database.close()
                  }
            })
        }
    }
  }

  /**
   * What a command that acts on several sources of the configuration asks first, once for all
   * of them: the configuration read and valid, the root of the lake, and the control plane
   * reached. Then `asked` says which sources it is for, from the control plane alone, with no
   * session of Spark; and each of them has a session of its own, one after another, as a
   * command of that source has it, with the control plane opened once.
   *
   * It reads no source, and goes on for one that is disabled, as an action of an operator
   * does; and for one that the configuration does not have, which the control plane names.
   *
   * @param asked the sources that the command acts on, by their ids, each with what `body` is
   *   given for it; or the code that the command ends in, where it cannot say, with what it
   *   said of it
   * @param goesOn asked before each source after the first: whether the command goes on to it
   * @return the code of each source that it acted on, in their order; or the code of what
   *   kept it from acting on any
   */
  def several[A](
      profilePath: Path,
      sourcesPath: Path,
      secrets: SecretResolver,
      err: PrintStream,
      done: String,
      waits: RunSession.LogStoreWaits,
      goesOn: () => Boolean
  )(
      asked: (Vector[Source], ControlDatabase) => Either[Int, Vector[(SourceId, A)]]
  )(body: (Among, A) => Int): Either[Int, Vector[Int]] = {
    val nothing = s"Nothing was $done."
    ConfigLoader.load(profilePath, sourcesPath) match {
      case Left(errors) =>
        errors.toChain.toVector.foreach(error => err.println(error.message))
        err.println(s"The configuration is not valid, and nothing was $done.")
        Left(Main.Exit.Permanent)

      case Right(Loaded(configuration, warnings)) =>
        warnings.foreach(warning => err.println(s"warning: ${warning.message}"))
        val profile = configuration.profile
        val refused = RunCommand.missingRoots(profile, landing = false) ++
          LocalDirectories.refused() ++ RunSession.jvmToUtc().left.toSeq
        if (refused.nonEmpty) {
          refused.foreach(problem => err.println(s"error: $problem"))
          err.println(nothing)
          Left(Main.Exit.Permanent)
        } else
          ControlDatabase.open(profile.databases.control, secrets) match {
            case Left(failure) =>
              err.println(s"error: ${Text.printable(failure.message)}")
              err.println(nothing)
              Left(failure match {
                case _: DatabaseFailure.Unreachable => Main.Exit.Transient
                case _: DatabaseFailure.Refused => Main.Exit.Permanent
              })
            case Right(database) =>
              try
                asked(configuration.sources, database).map { each =>
                  each.zipWithIndex.flatMap { case ((id, given), index) =>
                    Option.when(index == 0 || goesOn()) {
                      LogContext.ofSource(id) {
                        withSession(profile, id, err, nothing, waits) { spark =>
                          body(Among(profile, id, database, spark, configuration.sources), given)
                        }
                      }
                    }
                  }
                }
              finally database.close()
          }
    }
  }

  /**
   * The command, in a session of its own, which is stopped however it ends, and whose rows on
   * the local disks of the process are in directories of its own, open to its user alone and
   * deleted with it (`LocalDirectories`).
   */
  private def withSession(
      profile: Profile,
      source: SourceId,
      err: PrintStream,
      nothing: String,
      waits: RunSession.LogStoreWaits
  )(body: SparkSession => Int): Int =
    LocalDirectories.make(LocalDirectories.bases(profile.spark.settings)) match {
      case Left(problem) =>
        err.println(s"error: $problem")
        err.println(nothing)
        Main.Exit.Permanent
      case Right(local) =>
        try inSession(profile, source, err, nothing, waits, local)(body)
        finally local.delete().foreach(problem => err.println(s"warning: $problem"))
    }

  private def inSession(
      profile: Profile,
      source: SourceId,
      err: PrintStream,
      nothing: String,
      waits: RunSession.LogStoreWaits,
      local: LocalDirectories
  )(body: SparkSession => Int): Int = {
    val engine = RunSession.engine(profile, source, waits) + local.setting
    val spark = RunSession.open(RunSession.settings(profile, source, waits) + local.setting)
    try {
      val effective = spark.sparkContext.getConf.getAll.toMap ++ spark.conf.getAll
      val foreign = RunSession.foreign(effective, engine)
      if (foreign.nonEmpty) {
        foreign.foreach { case (key, reason) =>
          err.println(
            s"error: the Spark session has $key from outside the profile (spark-defaults.conf, " +
              s"a system property of the JVM, or --conf), and it $reason"
          )
        }
        err.println(nothing)
        Main.Exit.Permanent
      } else
        guarded(spark, profile, err, nothing).getOrElse(body(spark))
    } finally RunSession.close(spark)
  }

  /**
   * The startup guard of the LogStore, with the Hadoop configuration that Delta would hand it.
   *
   * @return the exit code, if the process may not start
   */
  private def guarded(
      spark: SparkSession,
      profile: Profile,
      err: PrintStream,
      nothing: String
  ): Option[Int] =
    try {
      StartupGuard.require(
        spark.sessionState.newHadoopConf(),
        new HadoopPath(profile.lake.uri.value)
      )
      None
    } catch {
      case refused: StartupRefusedException =>
        refused.problems.foreach(problem => err.println(s"error: $problem"))
        refused.coordinationFailure.foreach { failure =>
          err.println(s"error: the coordination database said: ${DatabaseFailure.said(failure)}")
        }
        err.println(nothing)
        Some(RunCommand.exitOfRefusal(refused))
    }
}
