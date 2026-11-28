package lakehouse.ingestion.engine.connector

import java.util.Locale

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.{EngineColumns, SqlIdentifier}

/**
 * The names under which a read gives the columns of its source (ADR-0025, as built P9.8).
 *
 * A read gives a row the columns of its source and two of the engine's, `_source_file` and
 * `_rescued_data` (`ReadResult.rows`), which the writer of Bronze knows by their names. A column
 * of the source under one of those names, case aside, would be taken for the engine's, or would
 * be a second column of one name in the rows of the read. So it is read under its name in Bronze,
 * by its rename (`schema.renames`), and refused without one. Every other column is read under its
 * own name, and renamed by the decision of the write (`SchemaDecision`): the decision renames
 * again the names that a read gives, which renames nothing twice, since a rename gives no old
 * name of another.
 */
object ReadNames {

  /** The columns of the engine that a read gives a row, under these names. */
  val OfTheRead: Seq[String] = Seq(EngineColumns.SourceFile, EngineColumns.RescuedData)

  /**
   * @param columns the columns of the source, as it writes them
   * @param renames the renames of the source, from the names as it writes them
   * @return each column with its name in the read; or what is wrong, to follow what has the
   *   columns: a column under a name of the read's own with no rename, or one whose name by its
   *   rename another column has, case aside
   */
  def of(
      columns: Seq[String],
      renames: Map[String, SqlIdentifier]
  ): Either[String, Seq[(String, String)]] = {
    def key(name: String): String = name.toLowerCase(Locale.ROOT)
    val ofTheRead = OfTheRead.map(key).toSet
    val named = columns.map { name =>
      name -> (if (ofTheRead(key(name))) renames.get(name).map(_.value) else Some(name))
    }
    val unnamed = named.collect { case (name, None) => name }
    if (unnamed.nonEmpty)
      Left(
        s"has columns under the names of the columns that a read gives a row of its own, case " +
          s"aside (${OfTheRead.mkString(", ")}): ${unnamed.map(Text.printable).mkString(", ")}. " +
          "A column of the source would be taken there for the engine's own, and needs another " +
          "name in Bronze (schema.renames)"
      )
    else {
      val read = named.collect { case (name, Some(as)) => name -> as }
      val clashes = read.collect {
        case (name, as) if name != as =>
          val others = read.collect {
            case (other, theirs) if other != name && key(theirs) == key(as) => other
          }
          Option.when(others.nonEmpty)(
            s"${Text.printable(name)}, which schema.renames gives the name $as, and " +
              others.map(Text.printable).mkString(", ")
          )
      }.flatten
      if (clashes.isEmpty) Right(read)
      else
        Left(
          s"has columns that would be one column of the read, case aside: " +
            s"${clashes.mkString("; ")}. A table of Delta takes them for one"
        )
    }
  }
}
