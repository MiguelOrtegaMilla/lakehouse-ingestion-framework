package lakehouse.ingestion.engine.connector

import java.util.Locale

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.SchemaPolicy.Renamed
import lakehouse.ingestion.core.config.{EngineColumns, SchemaPolicy, SqlIdentifier}

/**
 * The names under which a read gives the columns of its source (ADR-0025, as built P9.8).
 *
 * A read gives a row the columns of its source and some of the engine's: the file of the row,
 * with its size and its time (`EngineColumns.OfTheFile`), and `_rescued_data`
 * (`ReadResult.rows`), which the writer of Bronze knows by their names. A column
 * of the source under one of those names, case aside, would be taken for the engine's, or would
 * be a second column of one name in the rows of the read. So it is read under its name in Bronze,
 * by its rename (`schema.renames`), matched as the decision matches it (`SchemaPolicy.renameOf`),
 * and refused without one. Every other column is read under its own name, and renamed by the
 * decision of the write (`SchemaDecision`): the decision renames again the names that a read
 * gives, which renames nothing twice, since a rename gives no old name of another, case aside.
 */
object ReadNames {

  /** The columns of the engine that a read gives a row, under these names. */
  val OfTheRead: Seq[String] = EngineColumns.OfTheFile :+ EngineColumns.RescuedData

  /**
   * @param columns the columns of the source, as it writes them
   * @param renames the renames of the source, from the names as it writes them
   * @param oneColumnCaseAside whether the columns that differ only in their case are one column,
   *   as the fields of the records of JSON are (ADR-0025 §6), and not columns of one row
   * @return each column with its name in the read; or what is wrong, to follow what has the
   *   columns: a column under a name of the read's own with no rename, one that renames would
   *   give two names, or one whose name by its rename another column has, case aside
   */
  def of(
      columns: Seq[String],
      renames: Map[String, SqlIdentifier],
      oneColumnCaseAside: Boolean
  ): Either[String, Seq[(String, String)]] = {
    def key(name: String): String = name.toLowerCase(Locale.ROOT)
    val ofTheRead = OfTheRead.map(key).toSet
    val part = columns.toSet
    val underTheirs = columns.filter(name => ofTheRead(key(name))).map { name =>
      name -> SchemaPolicy.renameOf(renames, name, part, oneColumnCaseAside)
    }
    val unnamed = underTheirs.collect { case (name, Renamed.Kept) => name }
    val unclear = underTheirs.collect { case (name, Renamed.Unclear(by)) => name -> by }
    if (unnamed.nonEmpty)
      Left(
        s"has columns under the names of the columns that a read gives a row of its own, case " +
          s"aside (${OfTheRead.mkString(", ")}): ${unnamed.map(Text.printable).mkString(", ")}. " +
          "A column of the source would be taken there for the engine's own, and needs another " +
          "name in Bronze (schema.renames)"
      )
    else if (unclear.nonEmpty)
      Left(
        s"has columns under the names of the columns that a read gives a row of its own, case " +
          s"aside (${OfTheRead.mkString(", ")}), that renames of their names, case aside, " +
          "would give more than one name: " +
          unclear
            .map { case (name, by) =>
              s"${Text.printable(name)}, by ${by.map(Text.printable).mkString(", ")}"
            }
            .mkString("; ") +
          ". A rename of the column as the source writes it says which (schema.renames)"
      )
    else {
      val renamedTo = underTheirs.collect { case (name, Renamed.To(to, _)) =>
        name -> to.value
      }.toMap
      val read = columns.map(name => name -> renamedTo.getOrElse(name, name))
      val clashes = read.collect {
        case (name, as) if name != as =>
          // The spellings of one name of the records of JSON are one column, and no clash.
          val others = read.collect {
            case (other, theirs)
                if other != name && key(theirs) == key(as) &&
                  !(oneColumnCaseAside && key(other) == key(name)) =>
              other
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
