package lakehouse.ingestion.cli

import java.io.IOException
import java.nio.charset.{MalformedInputException, StandardCharsets}
import java.nio.file.{Files, NoSuchFileException, Path}
import java.util.Locale

import scala.jdk.CollectionConverters._

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.engine.erasure.Erasures

/**
 * The file that an erasure is given the keys of a person in (`erase --keys-file`; ADR-0035).
 *
 * It is text of UTF-8, one key a line, under a first line that names the columns of the key of
 * the source, each once, in whatever order: the values of a key with several columns are told
 * by those names, and not by the order in which somebody wrote them. A value is written as the
 * source has it. Values are apart by a comma; one that has a comma, or a quote, is between
 * double quotes, with a quote in it written twice; none goes on to another line.
 *
 * A key is never an argument of the command line, which a list of processes shows, and what is
 * wrong with the file is said by the number of a line, never by what the line has.
 */
private[cli] object KeysFile {

  /**
   * @return the keys of the file, each once; or what is wrong with it, with no value of a key
   */
  def read(path: Path, source: Source): Either[String, Erasures.Keys] =
    for {
      lines <- linesOf(path)
      header <- lines.headOption
        .toRight("is empty: its first line names the columns of the key of the source")
      // What a program that writes UTF-8 with a mark of its order starts a file with.
      named <- fields(header.stripPrefix("\uFEFF")).left.map(why => s"line 1 $why")
      columns = source.keys.map(_.value)
      order <- orderOf(named.map(_.trim), columns)
      keys <- lines.zipWithIndex.tail.foldLeft(
        Right(Vector.empty): Either[String, Vector[Vector[String]]]
      ) { case (read, (line, index)) =>
        for {
          before <- read
          values <- fields(line).left.map(why => s"line ${index + 1} $why")
          key <- Either.cond(
            values.size == columns.size,
            order.map(values),
            s"line ${index + 1} has ${values.size} ${if (values.size == 1) "value" else "values"}" +
              s", and its first line names ${columns.size}"
          )
        } yield before :+ key
      }
      // Whatever the engine says of a key, now or once it has typed it, it says by its line:
      // the key N is on the line N + 1, after the one that names the columns.
      known <- Erasures.Keys.of(source, keys, place => s"the key of line ${place + 1}")
    } yield known

  private def linesOf(path: Path): Either[String, Vector[String]] =
    try Right(Files.readAllLines(path, StandardCharsets.UTF_8).asScala.toVector)
    catch {
      case _: NoSuchFileException => Left("names a file that is not there")
      case _: MalformedInputException => Left("names a file that is not text of UTF-8")
      case failed: IOException =>
        Left(s"names a file that cannot be read (${failed.getClass.getSimpleName})")
    }

  /** Where each column of the key is in a line, in the order of the key of the source. */
  private def orderOf(
      named: Vector[String],
      columns: Vector[String]
  ): Either[String, Vector[Int]] = {
    def caseAside(name: String): String = name.toLowerCase(Locale.ROOT)
    val places = columns.map(column => named.indexWhere(caseAside(_) == caseAside(column)))
    Either.cond(
      named.size == columns.size && !places.contains(-1),
      places,
      s"names ${named.size} ${if (named.size == 1) "column" else "columns"} in its first line, " +
        s"which are not the columns of the key of the source, each once (${columns.mkString(", ")})"
    )
  }

  /** The values of a line; or what is wrong with it, with none of them. */
  private[cli] def fields(line: String): Either[String, Vector[String]] = {
    val values = Vector.newBuilder[String]
    val value = new StringBuilder
    var quoted = false
    var closed = false
    var wrong = Option.empty[String]
    var at = 0
    while (wrong.isEmpty && at < line.length) {
      val char = line.charAt(at)
      if (quoted) {
        if (char != '"') value.append(char)
        else if (at + 1 < line.length && line.charAt(at + 1) == '"') {
          value.append('"')
          at += 1
        } else {
          quoted = false
          closed = true
        }
      } else if (char == ',') {
        values += value.result()
        value.clear()
        closed = false
      } else if (closed) wrong = Some("has text after the quote that closes a value")
      else if (char == '"' && value.isEmpty) quoted = true
      else if (char == '"') wrong = Some("has a quote in a value that is not between quotes")
      else value.append(char)
      at += 1
    }
    wrong
      .orElse(Option.when(quoted)("has a quote that is not closed"))
      .toLeft {
        values += value.result()
        values.result()
      }
  }
}
