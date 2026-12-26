package lakehouse.ingestion.core.config

import java.util.Locale

/**
 * The columns that the tables of a source keep statistics of (ADR-0035).
 *
 * A table of Delta writes in its log, for each of its files, the least and the greatest value
 * of its columns, which is what lets a read that filters by a column skip the files that cannot
 * have its rows. Left to itself it does so of the first thirty-two columns of a table, whatever
 * they hold: two values of each column for each file, as they are, in a log that a `VACUUM`
 * does not clean, and that a mask of Silver does not reach.
 *
 * So the engine says which columns, and they are the ones that it needs and the ones that
 * whoever owns the source says:
 *
 *  - '''the columns of the engine''', which hold nothing of a row of the source, but for two.
 *    The one that keeps what a row had and its table has no column for (`_rescued_data`) is
 *    values of the source, and keeps none. The order of a row (`_source_order`) is the value of
 *    the watermark column of its source, and keeps them: it is what Silver tells the last
 *    image of a row by, and the configuration refuses a watermark column that the source says
 *    is of a person (`Source`);
 *  - '''the keys and the watermark column of the source''', which the engine reads its tables
 *    by;
 *  - '''the columns that the source says''' (`columns.<name>.statistics`): a date, an amount, a
 *    category, which a query filters by.
 *
 * '''And none that the source says is of a person, or hides''' (`pii`, `silver.mask`), whichever
 * of the three it is. Safe unless said, and files skipped where the owner of the source allows
 * it.
 *
 * What is given here is names, as the configuration has them. Which of them a table has, under
 * which type, and which it is partitioned by, a write sees.
 */
object StatisticsColumns {

  /** The columns of the engine that a table keeps statistics of, in Bronze and in Silver. */
  val OfTheEngine: Seq[String] =
    EngineColumns.All.filterNot(_ == EngineColumns.RescuedData) ++ EngineColumns.OfSilver

  /** The columns of the table of Bronze of a source, by the names that they have there. */
  def ofBronze(source: Source): Seq[String] = distinct(OfTheEngine ++ ofTheSource(source))

  /** The columns of the table of Silver of a source, by the names that Silver gives them. */
  def ofSilver(source: Source): Seq[String] =
    distinct(OfTheEngine ++ ofTheSource(source).map(SilverName.of))

  /**
   * The columns that the source says are of a person, or hides, by the names that they have in
   * its table of Bronze: a table that says that it keeps statistics of one says so no longer,
   * as one that the source came to say so of after the table was told (`BatchWrite`).
   */
  def notOfBronze(source: Source): Seq[String] = distinct(personalOf(source))

  /** And by the names that Silver gives them, in its table of Silver. */
  def notOfSilver(source: Source): Seq[String] = distinct(personalOf(source).map(SilverName.of))

  private def personalOf(source: Source): Seq[String] =
    source.columns.toSeq.sortBy(_._1).collect { case (name, spec) if spec.personal => name }

  /**
   * The columns of the source itself, by their names in Bronze, in the order that it says them.
   * The keys and the columns under `columns` are named so by the configuration. The watermark
   * column is named as the source has it, which a batch is read by, and Bronze has it under
   * the rename that takes it (`SchemaPolicy.nameInBronze`).
   */
  private def ofTheSource(source: Source): Seq[String] = {
    val watermark = source.load match {
      case Load.Incremental(watermark, _) =>
        Seq(SchemaPolicy.nameInBronze(source.schema.renames, watermark.column.value))
      case _ => Nil
    }
    val said = source.columns.toSeq.sortBy(_._1).collect {
      case (name, spec) if spec.statistics => name
    }
    val personal = source.columns.collect {
      case (name, spec) if spec.personal => caseAside(name)
    }.toSet
    (source.keys.map(_.value) ++ watermark ++ said).filterNot(name => personal(caseAside(name)))
  }

  // A name is matched with another case aside, as Spark and Delta tell columns apart.
  private def caseAside(name: String): String = name.toLowerCase(Locale.ROOT)

  private def distinct(names: Seq[String]): Seq[String] =
    names.foldLeft(Vector.empty[String]) { (kept, name) =>
      if (kept.exists(caseAside(_) == caseAside(name))) kept else kept :+ name
    }
}
