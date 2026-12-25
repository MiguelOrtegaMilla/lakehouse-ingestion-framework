package lakehouse.ingestion.cli

import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.{Files, Path, Paths}
import java.util.Comparator

import scala.util.Using
import scala.util.control.NonFatal

/**
 * The directories that the session of a run keeps its rows in, on the local disks of its
 * process: made by the run, open to the user of its process alone, and deleted when its session
 * has stopped.
 *
 * A run keeps the rows of every read apart from their source, on disk, and a pass of Silver
 * shuffles them: both are files of Spark's block manager, with the values of the rows in them,
 * not masked, and Spark narrows the permissions of none (`SparkLocalDiskContractSpec`). Where
 * Spark is told nothing they are under the temporary directory of the JVM, which every user of
 * the machine may list and read. So Spark is given a directory that nobody else may enter, one
 * under each directory that the profile names (`spark.local.dir` of its `spark.settings`, as
 * Spark reads it: several, with commas between them), or under the temporary directory of the
 * JVM.
 *
 * What it does not reach: the disks of the workers of a cluster, which are whoever starts the
 * workers' to keep (E1), and a process that is killed, whose directory stays, closed as it was
 * made, with what the run had kept.
 */
final class LocalDirectories private (val directories: Seq[Path]) {

  /** What the session is given: Spark's own setting, with the directories of the run. */
  def setting: (String, String) =
    LocalDirectories.Setting -> directories.map(_.toString).mkString(",")

  /**
   * Deletes the directories with all that is in them, once the session that had them has
   * stopped.
   *
   * @return each directory that could not be deleted, with why
   */
  def delete(): Seq[String] =
    directories.flatMap { directory =>
      try {
        if (Files.exists(directory))
          Using.resource(Files.walk(directory)) {
            _.sorted(Comparator.reverseOrder[Path]()).forEach(path => Files.delete(path))
          }
        None
      } catch {
        case NonFatal(failure) =>
          Some(
            s"the local directory of the run, $directory, could not be deleted " +
              s"(${failure.getClass.getSimpleName}: ${failure.getMessage}). It is open to the " +
              "user of the run alone, and may have rows that the run kept: delete it by hand"
          )
      }
    }
}

object LocalDirectories {

  /** Spark's setting for where it keeps what a job keeps on local disks. */
  val Setting = "spark.local.dir"

  /** What the name of every directory of a run begins with. */
  val Prefix = "lakehouse-ingestion-"

  /**
   * The variables of the environment that Spark takes its local directories from, in place of
   * its setting (pinned by `SparkLocalDiskContractSpec`).
   */
  val OfTheEnvironment: Seq[String] = Seq("SPARK_LOCAL_DIRS", "SPARK_EXECUTOR_DIRS")

  /**
   * The variable by which Spark takes its process for a container of YARN: it then keeps its
   * blocks under `LOCAL_DIRS` of the environment, before any of `OfTheEnvironment` and
   * whatever its setting says, and does not start where there is none (pinned by
   * `SparkLocalDiskContractSpec`). Other tools set it too, for a container of their own.
   */
  val OfAContainer = "CONTAINER_ID"

  /**
   * Why a run may not start, for each variable of the environment that would have Spark keep
   * its rows somewhere else than in the directories of the run, with nothing said.
   */
  def refused(environment: Map[String, String] = sys.env): Seq[String] =
    Option
      .when(environment.contains(OfAContainer)) {
        s"the environment has $OfAContainer, which Spark takes for a container of YARN: it " +
          "would keep the rows of a run under LOCAL_DIRS of the environment, in place of the " +
          "directory that the engine makes for them and opens to its user alone, and would " +
          s"not start where there is no LOCAL_DIRS. Unset $OfAContainer, and say where that " +
          s"directory is to be made in the profile, as $Setting of spark.settings"
      }
      .toSeq ++
      OfTheEnvironment.filter(environment.contains).map { variable =>
        s"the environment has $variable, and Spark would keep the rows of a run under it, in " +
          "place of the directory that the engine makes for them and opens to its user alone. " +
          s"Unset $variable, and say where that directory is to be made in the profile, as " +
          s"$Setting of spark.settings"
      }

  /**
   * Under what the directories of a run are made: what the profile names, as Spark would read
   * it, or the temporary directory of the JVM.
   *
   * @param settings the settings of Spark of the profile (`spark.settings`)
   */
  def bases(
      settings: Map[String, String],
      temporary: String = sys.props("java.io.tmpdir")
  ): Seq[Path] =
    settings
      .get(Setting)
      .toSeq
      .flatMap(_.split(","))
      .map(_.trim)
      .filter(_.nonEmpty) match {
      case Seq() => Seq(Paths.get(temporary))
      case said => said.distinct.map(Paths.get(_))
    }

  /**
   * Makes a directory under each of `bases`, which only the user of this process may list,
   * read or write. A base that is not there is made, as Spark would make it.
   *
   * @return the directories, or why one could not be made, with none left
   */
  def make(bases: Seq[Path]): Either[String, LocalDirectories] = {
    val made = Vector.newBuilder[Path]
    try {
      bases.foreach { base =>
        Files.createDirectories(base)
        made += Files.createTempDirectory(base, Prefix, OwnerAlone)
      }
      Right(new LocalDirectories(made.result()))
    } catch {
      case NonFatal(failure) =>
        new LocalDirectories(made.result()).delete(): Unit
        Left(
          s"no local directory could be made for the run under ${bases.mkString(", ")} " +
            s"(${failure.getClass.getSimpleName}: ${failure.getMessage}). The rows that a run " +
            "keeps while it works are kept in a directory that only its user may read, and it " +
            s"needs a disk that it can make one on, with the permissions of POSIX: say one in " +
            s"the profile, as $Setting of spark.settings"
        )
    }
  }

  private val OwnerAlone =
    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"))
}
