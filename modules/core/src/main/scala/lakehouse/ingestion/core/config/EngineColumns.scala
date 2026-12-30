package lakehouse.ingestion.core.config

import java.util.Locale

/**
 * The columns that the engine adds to the rows it writes (ADR-0008, discovery §20): what a row
 * says of where it came from and of the run that wrote it. They are one list, here, because
 * three things depend on it being the same: the writers that add them, the validation that
 * keeps a configuration from naming them, and the check that a source does not bring them.
 *
 * '''Reserved, case aside.''' Spark resolves the names of columns without regard to case by
 * default, and so does Delta: a column `_RUN_ID` of a source would be the engine's `_run_id`.
 * Names that merely start with `_` are not reserved, since sources have such columns (`_id`).
 */
object EngineColumns {

  /** The run that wrote the row: the attempt, which the audit trail has (ADR-0005 §1). */
  val RunId = "_run_id"

  /** The batch that the row is part of: the `txnVersion` of the write that added it. */
  val BatchSeq = "_batch_seq"

  /** When the run that wrote the row read it. */
  val IngestedAt = "_ingested_at"

  /** The file that the row was read from; none for a source that is no file. */
  val SourceFile = "_source_file"

  /**
   * The size of that file, in bytes, and when it was last changed, as the plan of the batch
   * had them: with its name, what the engine tells a file from one written again under the
   * same name by (ADR-0037 §1). The files that a table has read are in its rows.
   */
  val SourceFileSize = "_source_file_size"
  val SourceFileModifiedAt = "_source_file_modified_at"

  /**
   * The source of the row. Several sources may write one table (ADR-0010), and this is what
   * tells their rows apart: a table that several merge into is partitioned by it.
   */
  val SourceId = "_source_id"

  /** What of a record of text did not fit the columns that were expected (ADR-0008). */
  val RescuedData = "_rescued_data"

  /**
   * The order that the source gives the last change of the row: the value of its watermark
   * column, where it has one (ADR-0028 §3, §4).
   */
  val SourceOrder = "_source_order"

  /** The version of the Bronze table at which the last change of the row was committed. */
  val BronzeVersion = "_bronze_version"

  /** Whether the source no longer has the row (ADR-0028 §8). */
  val IsDeleted = "_is_deleted"

  /** When the engine marked the row as deleted. */
  val DeletedAt = "_deleted_at"

  /** The columns that the engine adds to every row of Bronze. */
  val All: Seq[String] = Seq(
    RunId,
    BatchSeq,
    IngestedAt,
    SourceFile,
    SourceFileSize,
    SourceFileModifiedAt,
    SourceId,
    RescuedData
  )

  /** Those that say the file of a row, which a read of files gives it, in their order. */
  val OfTheFile: Seq[String] = Seq(SourceFile, SourceFileSize, SourceFileModifiedAt)

  /**
   * The columns that the engine adds to a row of Silver, and that Bronze does not have
   * (ADR-0028 §10). A source may have none of them in Bronze either: a column of Bronze goes to
   * Silver under its name.
   */
  val OfSilver: Seq[String] = Seq(SourceOrder, BronzeVersion, IsDeleted, DeletedAt)

  /**
   * The columns of the engine that every row of a table of a source has, in Bronze and in
   * Silver: what a table that the engine did not make lacks, and a run cannot write without
   * (`maintain-table adopt`).
   */
  val OfEveryTable: Seq[String] = Seq(RunId, BatchSeq, SourceId)

  private def caseAside(names: Seq[String]): Map[String, String] =
    names.map(name => name.toLowerCase(Locale.ROOT) -> name).toMap

  private val ofBronzeCaseAside: Map[String, String] = caseAside(All)
  private val ofSilverCaseAside: Map[String, String] = caseAside(OfSilver)

  /**
   * The column of the engine that `name` is, case aside, if it is one: of those of Bronze or of
   * those of Silver. No column of a source has such a name.
   */
  def reserved(name: String): Option[String] =
    ofBronze(name).orElse(ofSilverCaseAside.get(name.toLowerCase(Locale.ROOT)))

  /**
   * The column that the engine adds to a row of Bronze that `name` is, case aside, if it is
   * one. A table of Bronze may have a column of its source under a name of `OfSilver`, written
   * before those were the engine's: it is a column of the source there, and not the engine's.
   */
  def ofBronze(name: String): Option[String] =
    ofBronzeCaseAside.get(name.toLowerCase(Locale.ROOT))

  /**
   * Why a field that names a column of a source cannot name this one, if it is a column of the
   * engine: a column of the source by one of those names would be two columns of one name in a
   * table.
   *
   * @param field the path of the field, for the problem
   */
  def refused(field: String, name: String): Option[Read.Problem] =
    reserved(name).map { column =>
      val which = if (column == name) column else s"$column, case aside"
      val rows = if (OfSilver.contains(column)) "every row of Silver" else "every row"
      Read.Problem(
        field,
        s"is $name, which is $which: a column that the engine adds to $rows, and not one " +
          "of the source. A source that has a column of that name renames it (schema.renames)"
      )
    }
}
