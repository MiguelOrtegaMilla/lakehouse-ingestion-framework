package lakehouse.ingestion.logstore.coordination

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._
import scala.util.Using

/**
 * The migrations of schema `delta_coordination`, as files, and the rule that each one written
 * from now on is held to (ADR-0036, As built P12.8).
 *
 * '''A migration starts by locking the version of the schema against every reader.''' A claim
 * reads the version in the first statement of its transaction, and an announcement in the
 * statement that announces: each holds the table of the version from there to its end. So a
 * migration that asks for that table to itself, before anything else, waits for every claim and
 * every announcement that is in flight, which are made on the schema of before; and every one
 * that comes after it waits for the migration, and reads the version that it left. So no claim
 * and no announcement of a process that has those statements, which are of V7, is taken on the
 * schema that a later migration left: a build of before them is not held by this, and is the
 * reason that the schemas are migrated with every run stopped.
 *
 * It is the first statement, and not a later one, so that a migration takes its tables in the
 * order in which a claim does: a migration that altered the table of the epochs and then
 * waited for the version would wait for a claim that waits for it.
 *
 * '''And it keeps the lock until it ends''': it is one transaction, which Flyway makes of each
 * script, and ends none of its own. Nor is there anything in the directory but the migrations,
 * each a script named for its version: a callback of Flyway, or a script that is run again, is
 * a change of the schema that this rule would not see.
 */
object CoordinationMigrationFiles {

  /** The last migration that was written before the rule. Those up to it are never edited. */
  val LastBeforeTheRule = 7

  /** What a migration after that one starts with, as its first statement. */
  val LockFirst = "LOCK TABLE delta_coordination.schema_version IN ACCESS EXCLUSIVE MODE"

  /** A migration: its version, the name of its file and its text. */
  final case class Migration(version: Int, name: String, sql: String) {

    /** Whether it starts by locking the version of the schema against every reader. */
    def locksFirst: Boolean = firstStatement(sql) == LockFirst

    /**
     * Whether it leaves its transaction to end where the script does, and the lock with it: no
     * statement of its own ends it, nor readies it to be ended elsewhere. Each statement is
     * looked at by its first words, wherever on a line it starts; what is within a comment, a
     * text or the body of a function, which ends with an `END` of its own, is none.
     */
    def keepsItsTransaction: Boolean = !statements(sql).exists(EndsATransaction.matches)

    /** The rule, whole. */
    def holdsTheVersionToItself: Boolean = locksFirst && keepsItsTransaction

    /** The versions that it sets the schema to, in the order in which it sets them. */
    def setsTheVersionTo: Seq[Int] = SetsTheVersion.findAllMatchIn(sql).map(_.group(1).toInt).toSeq
  }

  private val Named = """V(\d+)__.+\.sql""".r

  // `ROLLBACK TO` a savepoint ends nothing.
  private val EndsATransaction =
    """(?is)(?:COMMIT|ABORT|END|PREPARE\s+TRANSACTION|ROLLBACK(?!\s+TO\b))\b.*""".r

  private val NotStatements = Seq(
    // A comment to the end of its line, the body of a function between its dollars, a text.
    """(?m)--.*$""".r,
    """(?s)\$(\w*)\$.*?\$\1\$""".r,
    """(?s)'(?:[^']|'')*'""".r
  )

  /** The statements of a script, each without what is no statement of it, and trimmed. */
  def statements(sql: String): Seq[String] =
    NotStatements
      .foldLeft(sql)((left, not) => not.replaceAllIn(left, " "))
      .split(';')
      .toSeq
      .map(_.trim)
      .filter(_.nonEmpty)

  private val SetsTheVersion =
    """(?m)^(?:UPDATE delta_coordination\.schema_version SET version = |INSERT INTO delta_coordination\.schema_version \(version\) VALUES \()(\d+)\)?;""".r

  /**
   * The first statement of a script, without the semicolon that ends it, with each run of
   * blanks as one space: what comes after the lines that are empty or a comment of SQL (`--`).
   * A script that starts with anything else, as a comment in a block, starts with that.
   */
  def firstStatement(sql: String): String =
    sql.linesIterator
      .map(_.trim)
      .dropWhile(line => line.isEmpty || line.startsWith("--"))
      .mkString(" ")
      .takeWhile(_ != ';')
      .trim
      .replaceAll("\\s+", " ")

  /** Every migration of the schema that the build has, by its version. */
  def ofTheBuild: Seq[Migration] =
    files
      .collect { case (file, name @ Named(version)) =>
        Migration(version.toInt, name, new String(Files.readAllBytes(file), UTF_8))
      }
      .sortBy(_.version)

  /** What the directory of the migrations has that is not a migration named for its version. */
  def notMigrations: Seq[String] =
    files.map(_._2).filterNot(Named.pattern.matcher(_).matches).sorted

  private def files: Seq[(Path, String)] = {
    val directory: Path = Paths.get(
      Option(getClass.getResource("/db/migration/delta_coordination"))
        .getOrElse(throw new IllegalStateException("the migrations are not on the classpath"))
        .toURI
    )
    Using.resource(Files.list(directory)) { listed =>
      listed.iterator.asScala.toVector.map(file => file -> file.getFileName.toString)
    }
  }
}
