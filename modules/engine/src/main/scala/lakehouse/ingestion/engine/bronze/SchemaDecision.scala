package lakehouse.ingestion.engine.bronze

import java.text.Normalizer
import java.util.Locale

import scala.collection.mutable

import lakehouse.ingestion.core.config.SchemaPolicy.{
  OnMissingColumn,
  OnNewColumn,
  OnTypeChange,
  Renamed
}
import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.{ColumnSpec, EngineColumns, SchemaPolicy}
import lakehouse.ingestion.engine.connector.ReadResult.Part
import lakehouse.ingestion.engine.delta.SchemaChange.{Inside, Step, Within}
import lakehouse.ingestion.engine.delta.{DeltaNames, SchemaChange}
import org.apache.spark.sql.types._

/**
 * The schema policy of a source as a function with no I/O (ADR-0025): what the rows of a batch
 * are to be in their table, or every reason why the table does not take them.
 *
 * It is given the parts of a read (`ReadResult.Part`), in the order of its plan; the schema of
 * the table, if there is one; and the policy of the source. It is made at each attempt of a
 * write, against the snapshot on which the write commits (ADR-0025 §1, §10), and gives the same
 * for the same three.
 *
 *   - '''Names.''' A column of the source is given its name in Bronze by `schema.renames`, matched
 *     by its name as the read has it, or else case aside where its part has no other column of
 *     that name as written (`SchemaPolicy.renameOf`; §5, §6), and in its form of Unicode: a
 *     rename that only a column in another form has is refused, as names are not normalized.
 *     The fields of records of JSON are one column for each name, case aside, over the read,
 *     and are renamed together. A column that renames would give two names is refused. A name
 *     of the engine's, case aside, and one that a table of Delta cannot have, are refused: a
 *     rename is the way on. The same rule is what a connector asks before it plans (`namesOf`).
 *     A name is shown in a message with nothing in it that ends a line (`Text.printable`).
 *   - '''One row.''' Names that differ only in their case are one column for Delta. In a part
 *     whose rows have every one of its columns, two such are two columns of one row, and are
 *     refused; and so are two names of one rename.
 *   - '''A part with no record''' (`Part.Whole.rows`), as a header alone or a file of Parquet of
 *     no row, is no part of the decision: its columns, their names and their types are not the
 *     batch's, and it is held to no column. A part says of its schema by its rows: one that gives
 *     Bronze none changes nothing of its table, whatever it is read with.
 *   - '''The batch.''' Its columns are those of its parts, by name and case aside, in the order in
 *     which they are first met, under the first spelling met. A column of two types has the wider,
 *     where one is a widening of the other (§3); two that are not refuse the batch (§7).
 *   - '''The table.''' Where there is none, the batch makes it as it is, whatever the policy says
 *     but `on_missing_column: fail`. Otherwise a column takes the spelling of the table. A type
 *     that the table has, or one narrower than it, is cast to the type of the table, under any
 *     policy; a wider one is widened under `widen`, and refused under `fail`; any other is
 *     refused. A column that the table does not have is added, rescued or refused; one that the
 *     read lacks is null or refused. A column that the configuration says holds personal data or
 *     is masked (`columns`) is never rescued: its values would be out of reach of a mask of
 *     Silver.
 *   - '''A column missing, under `fail`.''' No row is given nothing in a column that its part did
 *     not have. Each part whose rows each have every column of it (`Part.Whole`) is to have every
 *     column of the table as its commit leaves it: those of the table, those that the batch adds,
 *     and, with no table, those that the batch makes it with. So whether a file is refused does
 *     not depend on the files that it is read with. The records of JSON (`Part.Sparse`) each
 *     have some of their columns, and are held as one: a column is refused that none of them has.
 *
 * The columns of the engine are not compared: a read gives those of the source alone, and those
 * of the table are the engine's. A batch with no row writes nothing (ADR-0025 §11), and is never
 * decided: a read to decide has a part with a record at least.
 */
object SchemaDecision {

  /**
   * A column of the rows as they are written.
   *
   * @param name its name in the table
   * @param dataType its type in the table, to which the values read are cast
   * @param read the names of the read that give it, in the order in which they were met: one,
   *   or the spellings and the names of a rename that are one column; none, for a column of the
   *   table that the read lacks, which has nothing in it
   */
  final case class Column(name: String, dataType: DataType, read: Vector[String])

  /**
   * The rows of a batch, as the table is to take them.
   *
   * @param columns the columns of the rows, in the order of the table, and then those added
   * @param rescued the columns of the read that go to `_rescued_data`, under the name and with
   *   the type that the read gives them
   */
  final case class Adjustment(
      columns: Vector[Column],
      rescued: Vector[Column],
      change: SchemaChange
  ) {

    /** The schema of the rows as written, without the columns of the engine. */
    def schema: StructType = StructType(columns.map(c => StructField(c.name, c.dataType)))
  }

  /** Why the table does not take the rows of a batch: one reason at least. */
  final case class Refusal(reasons: Vector[Reason]) {
    require(reasons.nonEmpty, "a refusal has a reason")

    def message: String = reasons.map(_.message).mkString("; ")
  }

  /** One reason why the table does not take the rows of a batch. */
  sealed trait Reason {
    def message: String
  }

  object Reason {

    /** A name, or what a part is, as a line can have it: nothing in it ends the line. */
    private[bronze] def shown(text: String): String = Text.printable(text)

    /** A type as a line can have it: the names of its fields are the source's. */
    private def typed(dataType: DataType): String = shown(dataType.sql)

    /** A column, or a field within one by its path (ADR-0027 §6). */
    private def subject(column: String, path: Vector[Step]): String =
      if (path.isEmpty) s"the column ${shown(column)}"
      else s"the field ${Inside(column, path).shown}"

    /** In which form of Unicode a name is, and how many characters it has. */
    private def form(name: String): String = {
      val characters = name.codePointCount(0, name.length)
      val in =
        if (Normalizer.isNormalized(name, Normalizer.Form.NFC)) "NFC"
        else if (Normalizer.isNormalized(name, Normalizer.Form.NFD)) "NFD"
        else "neither NFC nor NFD"
      s"in $in, of $characters characters"
    }

    /**
     * A rename whose old name no column of the read has as it is written, and a column has in
     * another form of Unicode (NFC against NFD): the same letters, of other characters. Names are
     * not normalized, and the column is not renamed: what the rename was written for would be
     * left undone without a word, the column added under the name that it has.
     */
    final case class RenameInAnotherForm(key: String, column: String, part: String) extends Reason {
      def message: String =
        s"schema.renames has ${shown(key)} (${form(key)}), which no column of ${shown(part)} " +
          s"is as it is written, nor case aside, and the column ${shown(column)} " +
          s"(${form(column)}) is that name in another form of Unicode: a rename takes a column " +
          "by its name as the source writes it, or case aside, and names are not normalized. " +
          "The rename is to be written as the source writes the name"
    }

    /**
     * A column that renames of its name, case aside, would give more than one name: none of them
     * is of the column as the source writes it, or the column is the fields of records of JSON
     * in several spellings, each renamed otherwise. Taking one would be a guess.
     */
    final case class RenameUnclear(column: String, by: Vector[String], part: String)
        extends Reason {
      def message: String =
        s"the column ${shown(column)} of ${shown(part)} is, case aside, the old name of " +
          s"renames that give it more than one name (${by.map(shown).mkString(", ")} in " +
          "schema.renames), and which it takes is not known. A rename of the column as the " +
          "source writes it says which, and the spellings of a field of records of JSON, which " +
          "are one column, are to be given one name (schema.renames)"
    }

    /** A name of a column of the source that Bronze cannot have as it is. */
    sealed trait NameOfTheSource extends Reason {
      def column: String
    }

    /** A column of the source under a name of the engine's, case aside. */
    final case class EngineName(column: String, engine: String) extends NameOfTheSource {
      def message: String =
        s"the column ${shown(column)} of the source is under a name of the engine's " +
          s"($engine, case " +
          "aside), and needs another in Bronze (schema.renames)"
    }

    /** A column whose name a table of Delta cannot have. */
    final case class NameRefused(column: String) extends NameOfTheSource {
      def message: String =
        s"the column ${shown(column)} of the source has a space, a tab, a line break or one " +
          "of ,;{}()= " +
          "in its name, which a table of Delta does not take, and needs another in Bronze " +
          "(schema.renames)"
    }

    /** Two columns of one row whose names differ only in their case. */
    final case class OneNameTwice(columns: Vector[String], part: String) extends Reason {
      def message: String =
        s"the columns ${columns.map(shown).mkString(", ")} of one row of ${shown(part)} " +
          "differ only in their case, " +
          "and a table of Delta takes them for one"
    }

    /** Two columns of one row that are renamed to one column of Bronze. */
    final case class RenamedTogether(columns: Vector[String], to: String, part: String)
        extends Reason {
      def message: String =
        s"the columns ${columns.map(shown).mkString(", ")} of one row of ${shown(part)} are " +
          s"both ${shown(to)} in Bronze " +
          "(schema.renames)"
    }

    /**
     * Two fields of one struct whose names differ only in their case: Delta refuses them
     * (ADR-0027 §2).
     */
    final case class FieldTwice(
        column: String,
        path: Vector[Step],
        fields: Vector[String],
        part: String
    ) extends Reason {
      def message: String =
        s"the fields ${fields.map(shown).mkString(", ")} of ${subject(column, path)} in one row " +
          s"of ${shown(part)} differ only in their case, and a table of Delta takes them for one"
    }

    /**
     * A field within a struct whose name a table of Delta cannot have. A rename is of a column,
     * and not of a field within it (ADR-0027 §7).
     */
    final case class FieldNameRefused(column: String, path: Vector[Step], part: String)
        extends Reason {
      def message: String =
        s"${subject(column, path)} of ${shown(part)} has a space, a tab, a line break or one of " +
          ",;{}()= in its name, which a table of Delta does not take. A rename is of a column, " +
          "and not of a field within one: the source is to write the field under another name"
    }

    /** A column of two types in the parts of a batch, neither a widening of the other. */
    final case class TwoTypes(
        column: String,
        first: DataType,
        firstPart: String,
        second: DataType,
        secondPart: String,
        path: Vector[Step] = Vector.empty
    ) extends Reason {
      def message: String =
        s"${subject(column, path)} is ${typed(first)} in ${shown(firstPart)} and " +
          s"${typed(second)} in ${shown(secondPart)}, " +
          "and neither type is a widening of the other"
    }

    /**
     * A column that the table does not have, under `on_new_column: rescue`, that the
     * configuration says holds personal data or is masked. Rescued, its values would be in
     * `_rescued_data`, where a mask of Silver, which is of a column by its name, does not reach
     * them.
     *
     * @param declared the name under which `columns` says it
     */
    final case class PersonalRescued(
        column: String,
        dataType: DataType,
        part: String,
        declared: String,
        path: Vector[Step] = Vector.empty
    ) extends Reason {
      def message: String = {
        val holds = if (path.isEmpty) "it holds" else s"the column ${shown(column)} holds"
        s"${subject(column, path)} (${typed(dataType)}) of ${shown(part)} is not in the " +
          "table, and " +
          s"columns.$declared says that $holds personal data or is masked: rescued, its " +
          "values would be in _rescued_data, where no mask of a column reaches them " +
          "(schema.on_new_column: rescue). It is written once the policy of the source adds it " +
          "(schema.on_new_column: add), or a rename gives it a column of the table " +
          "(schema.renames)"
      }
    }

    /** A column, or a field, that the table does not have, under `on_new_column: fail`. */
    final case class NewColumn(
        column: String,
        dataType: DataType,
        part: String,
        path: Vector[Step] = Vector.empty
    ) extends Reason {
      def message: String =
        s"${subject(column, path)} (${typed(dataType)}) of ${shown(part)} is not in the " +
          "table, and the policy " +
          "of the source takes no new column (schema.on_new_column: fail)"
    }

    /**
     * A column of the table as the commit of the rows leaves it, that the read lacks, under
     * `on_missing_column: fail`.
     *
     * @param lacking the parts of the read whose rows each have every column of theirs and not
     *   this one, in the order of the plan; none, where the column is in no record of a read of
     *   records that each have some of their columns
     * @param from the part that has the column first, for a column that the table does not have
     *   yet: one that the batch adds to it, or makes it with; none, for a column of the table
     * @param path that of a field within the column, which the parts lack (ADR-0027 §2)
     */
    final case class MissingColumn(
        column: String,
        lacking: Vector[String],
        from: Option[String] = None,
        path: Vector[Step] = Vector.empty
    ) extends Reason {
      def message: String = {
        val of = from.fold(" of the table")(part =>
          s" of ${shown(part)}, which the table does not have yet,"
        )
        s"${subject(column, path)}$of is not in ${parts(lacking)}, and the policy of the " +
          "source takes no column missing (schema.on_missing_column: fail)"
      }
    }

    /** How many parts a reason names, before it says how many more. */
    private val Named = 3

    /** The parts that a reason names: the read, or some of them, and how many more. */
    private def parts(labels: Vector[String]): String = labels.map(shown) match {
      case Vector() => "the read"
      case Vector(one) => one
      case few if few.size <= Named => s"${few.init.mkString(", ")} or ${few.last}"
      case many =>
        s"${many.take(Named).mkString(", ")} or ${many.size - Named} more parts of the read"
    }

    /** A widening of a type, under `on_type_change: fail`. */
    final case class TypeChanged(
        column: String,
        from: DataType,
        to: DataType,
        part: String,
        path: Vector[Step] = Vector.empty
    ) extends Reason {
      def message: String =
        s"${subject(column, path)} is ${typed(from)} in the table and ${typed(to)} in " +
          s"${shown(part)}, a widening " +
          "that the policy of the source does not make (schema.on_type_change: fail)"
    }

    /**
     * A change of a type that is no widening, under any policy: of a column, of a field within
     * one, or of the key of a map other than a widening (ADR-0027 §2).
     */
    final case class Incompatible(
        column: String,
        table: DataType,
        read: DataType,
        part: String,
        path: Vector[Step] = Vector.empty
    ) extends Reason {
      def message: String =
        s"${subject(column, path)} is ${typed(table)} in the table and ${typed(read)} in " +
          s"${shown(part)}, which is " +
          "no widening that the engine makes: another column of Bronze takes it " +
          "(schema.renames)"
    }
  }

  import Reason._

  /**
   * @param parts the parts of the read, in the order of its plan: one with a record at least
   * @param table the schema of the table, with the columns of the engine; none, if there is no
   *   table yet
   * @param declared what the configuration of the source says of single columns, by their name
   *   in Bronze (`columns`): one that holds personal data, or that Silver masks, is never
   *   rescued
   */
  def decide(
      parts: Seq[Part],
      table: Option[StructType],
      policy: SchemaPolicy,
      declared: Map[String, ColumnSpec]
  ): Either[Refusal, Adjustment] = {
    val decided = withRecords(parts)
    require(
      decided.nonEmpty,
      "a read to decide has a part with a record at least: the engine writes a batch with rows " +
        "alone, and a row is of a part with a record"
    )
    val reasons = Vector.newBuilder[Reason]
    val (ofTheNames, usable) = names(decided, policy)
    reasons ++= ofTheNames
    val (batch, mixed) = unified(usable)
    reasons ++= mixed
    val held = Unpadded(
      policy,
      wholesOf(decided, usable),
      batch.map(_.key).toSet,
      batch.map(c => c.key -> c.parts).toMap
    )
    val adjusted =
      table.fold(made(batch, held))(against(batch, _, policy, personal(declared), held))
    adjusted.left.foreach(reasons ++= _)
    val all = reasons.result()
    adjusted match {
      case Right(adjustment) if all.isEmpty => Right(adjustment)
      case _ => Left(Refusal(all))
    }
  }

  /**
   * What the names of the columns of a read refuse, before anything is compared: a name that
   * Bronze cannot have, two columns of one row that are to be one, and a rename written in
   * another form of Unicode than the name of its column. What a connector asks before it plans a
   * batch, as the decision asks it at each write: one rule, in one place.
   */
  def namesOf(parts: Seq[Part], policy: SchemaPolicy): Vector[Reason] =
    names(withRecords(parts), policy)._1

  /** The parts of a read that the decision is of: each with a record (`Part.Whole.rows`). */
  private def withRecords(parts: Seq[Part]): Vector[Part] =
    parts.toVector.filter {
      case whole: Part.Whole => whole.rows
      case _: Part.Sparse => true
    }

  /** The reasons of `namesOf`, and the columns of the read that are compared after them. */
  private def names(parts: Vector[Part], policy: SchemaPolicy): (Vector[Reason], Vector[Read]) = {
    val reads = named(parts, policy)
    val refusedNames = namesRefused(reads)
    // A column whose name is refused is said once, and not compared again as a column.
    val usable = reads.filterNot(read => refusedNames.exists(_.column == read.name))
    // Said once for a column: the spellings of a field of JSON are one.
    val unclear = reads.filter(_.unclear).distinctBy(r => if (r.whole) r.name else r.key).map {
      read => RenameUnclear(read.name, read.by, read.label)
    }
    (
      refusedNames ++ inAnotherForm(reads, policy) ++ unclear ++ rowsRefused(usable) ++
        fieldsRefused(usable),
      usable
    )
  }

  /**
   * Within the structs of a column, at any depth: two fields of one struct whose names differ only
   * in their case, and a field whose name Delta refuses (ADR-0027 §2, §7). Each once for a column
   * and a path, by the first part that has it.
   */
  private def fieldsRefused(reads: Vector[Read]): Vector[Reason] = {
    def within(column: String, t: DataType, path: Vector[Step], part: String): Vector[Reason] =
      t match {
        case struct: StructType =>
          val fields = struct.fields.toVector
          inOrder(fields)(f => keyOf(f.name)).collect {
            case (_, same) if same.size > 1 => FieldTwice(column, path, same.map(_.name), part)
          } ++ fields.filterNot(f => DeltaNames.fits(f.name)).map { f =>
            FieldNameRefused(column, path :+ Step.Field(f.name), part)
          } ++ fields.flatMap(f => within(column, f.dataType, path :+ Step.Field(f.name), part))
        case ArrayType(element, _) => within(column, element, path :+ Step.Element, part)
        case MapType(key, value, _) =>
          within(column, key, path :+ Step.Key, part) ++
            within(column, value, path :+ Step.Value, part)
        case _ => Vector.empty
      }
    reads
      .flatMap(read => within(read.spelling, read.dataType, Vector.empty, read.label))
      .distinctBy {
        case FieldTwice(column, path, _, _) => ("twice", keyOf(column), path)
        case FieldNameRefused(column, path, _) => ("refused", keyOf(column), path)
        case other => ("other", other.message, Vector.empty)
      }
  }

  /**
   * Each rename whose old name no column of the read has, with each column that has it in
   * another form of Unicode and is renamed by no rename of its own.
   */
  private def inAnotherForm(reads: Vector[Read], policy: SchemaPolicy): Vector[Reason] = {
    def form(name: String): String = keyOf(Normalizer.normalize(name, Normalizer.Form.NFC))
    // The old names that a column was matched by, as written or case aside, and those of renames
    // that a column was matched by and are unclear: each has its column.
    val matched = reads.flatMap(_.by).toSet
    val byForm = reads.filter(_.by.isEmpty).groupBy(read => form(read.name))
    policy.renames.keys.toVector.filterNot(matched).flatMap { key =>
      byForm
        .getOrElse(form(key), Vector.empty)
        .distinctBy(_.name)
        .map(read => RenameInAnotherForm(key, read.name, read.label))
    }
  }

  /**
   * A column of a part of the read, with its name in Bronze.
   *
   * @param whole whether each row of its part has every column of it
   * @param renamed whether a rename gave it its name in Bronze
   * @param by the old names of the renames that gave it its name; or, for one that renames would
   *   give more than one name, which are left undone, of those renames
   */
  final private case class Read(
      part: Int,
      label: String,
      whole: Boolean,
      name: String,
      spelling: String,
      dataType: DataType,
      renamed: Boolean,
      by: Vector[String]
  ) {
    def key: String = keyOf(spelling)

    /** Whether renames would give it more than one name. */
    def unclear: Boolean = !renamed && by.nonEmpty
  }

  /**
   * A column of the batch: one name, case aside, over its parts.
   *
   * @param dataType its type over the parts: their union (ADR-0027 §4)
   * @param parts each part that has it, in the order of the plan: what it is, the type that it
   *   has the column of, and whether it is held to every column of it: each of its rows has them
   */
  final private case class Unified(
      spelling: String,
      dataType: DataType,
      firstPart: String,
      read: Vector[String],
      parts: Vector[(String, DataType, Boolean)]
  ) {
    def key: String = keyOf(spelling)

    /** The first part that has the column, or a field within it, of the type given. */
    def partWith(path: Vector[Step], dataType: DataType): String =
      parts
        .collectFirst {
          case (label, t, _) if typeAt(t, path).exists(sameType(_, dataType)) => label
        }
        .getOrElse(partHaving(path).getOrElse(firstPart))

    /** The first part that has a field within the column. */
    def partHaving(path: Vector[Step]): Option[String] =
      parts.collectFirst { case (label, t, _) if typeAt(t, path).isDefined => label }
  }

  private def keyOf(name: String): String = name.toLowerCase(Locale.ROOT)

  /**
   * The columns that the configuration says hold personal data or are masked, by their key, each
   * with the name under which it says it. Case aside, as Delta tells columns apart.
   */
  private def personal(declared: Map[String, ColumnSpec]): Map[String, String] =
    declared.collect {
      case (name, spec) if spec.pii.nonEmpty || spec.mask.nonEmpty => keyOf(name) -> name
    }

  private def named(parts: Vector[Part], policy: SchemaPolicy): Vector[Read] = {
    // The fields of records of JSON are one column for each name, case aside, over the read
    // (§6): a name is renamed as each of its spellings is, wherever it is.
    val ofTheRecords = parts.collect { case part: Part.Sparse => part.schema.fieldNames }.flatten
    for {
      (part, index) <- parts.zipWithIndex
      field <- part.schema.fields.toVector
    } yield {
      val renamed = part match {
        case _: Part.Whole =>
          SchemaPolicy.renameOf(policy.renames, field.name, part.schema.fieldNames.toSet, false)
        case _: Part.Sparse =>
          SchemaPolicy.renameOf(policy.renames, field.name, ofTheRecords.toSet, true)
      }
      val (spelling, by) = renamed match {
        case Renamed.To(to, by) => (to.value, by)
        case Renamed.Unclear(by) => (field.name, by)
        case Renamed.Kept => (field.name, Vector.empty)
      }
      Read(
        index,
        part.label,
        part.isInstanceOf[Part.Whole],
        field.name,
        spelling,
        field.dataType,
        renamed.isInstanceOf[Renamed.To],
        by
      )
    }
  }

  /** The names of the source that Bronze cannot have, each once. */
  private def namesRefused(reads: Vector[Read]): Vector[NameOfTheSource] =
    reads
      .distinctBy(_.spelling)
      .flatMap { read =>
        EngineColumns.reserved(read.spelling).map(EngineName(read.name, _)).toVector ++
          (if (DeltaNames.fits(read.spelling)) Vector.empty else Vector(NameRefused(read.name)))
      }

  /** Two columns of one row of a part, wherever every row of the part has every column. */
  private def rowsRefused(reads: Vector[Read]): Vector[Reason] =
    reads
      .filter(_.whole)
      .groupBy(_.part)
      .toVector
      .sortBy(_._1)
      .flatMap { case (_, ofPart) =>
        inOrder(ofPart)(_.key).collect {
          case (_, same) if same.size > 1 && same.exists(_.renamed) =>
            RenamedTogether(same.map(_.name), same.head.spelling, same.head.label)
          case (_, same) if same.size > 1 =>
            OneNameTwice(same.map(_.name), same.head.label)
        }
      }

  /** The elements by their key, in the order in which each key is first met. */
  private def inOrder[A](as: Vector[A])(key: A => String): Vector[(String, Vector[A])] = {
    val groups = mutable.LinkedHashMap.empty[String, Vector[A]]
    as.foreach(a => groups.updateWith(key(a))(had => Some(had.getOrElse(Vector.empty) :+ a)))
    groups.toVector
  }

  /** The columns of the batch, and its columns of two types that neither widens to the other. */
  private def unified(reads: Vector[Read]): (Vector[Unified], Vector[Reason]) = {
    val mixed = Vector.newBuilder[Reason]
    val columns = inOrder(reads)(_.key).map { case (_, same) =>
      val first = same.head
      val parts = same.map(read => (read.label, read.dataType, read.whole))
      val dataType = joined(first.spelling, parts).fold(
        { case (twoTypes, before) => mixed += twoTypes; before },
        identity
      )
      Unified(first.spelling, dataType, first.label, same.map(_.name).distinct, parts)
    }
    (columns, mixed.result())
  }

  /**
   * The type of a column over the parts of a batch that have it, by the rule of ADR-0027 §4: what
   * the decision compares with the table, and what a connector gives the groups of a batch before
   * it joins them, so that both are one.
   *
   * @param parts what each part is, and the type that it has the column of, in the order of the
   *   plan: one at least
   * @return the type; or the first two types, at a path, of which neither widens to the other
   */
  def unionOf(column: String, parts: Seq[(String, DataType)]): Either[TwoTypes, DataType] =
    joined(column, parts.toVector.map { case (label, t) => (label, t, true) }).left.map(_._1)

  /**
   * The union of the types of a column over its parts, in the order of the plan. At the first
   * pair that neither widens to the other, the column is of two types, said once with the union
   * of the parts before.
   */
  private def joined(
      column: String,
      parts: Vector[(String, DataType, Boolean)]
  ): Either[(TwoTypes, DataType), DataType] = {
    require(parts.nonEmpty, "a column of a batch is of a part at least")
    parts.tail.foldLeft[Either[(TwoTypes, DataType), DataType]](Right(parts.head._2)) {
      case (Right(current), (label, t, _)) =>
        union(current, t, Vector.empty).left.map { case (path, had, other) =>
          val of = Unified(column, current, parts.head._1, Vector.empty, parts)
          (TwoTypes(column, had, of.partWith(path, had), other, label, path), current)
        }
      case (refused, _) => refused
    }
  }

  /**
   * The type of a column over two parts (ADR-0027 §4): the fields of a struct by their names,
   * case aside, under the first spelling, a field that one of them lacks with a null in the
   * other's rows; the elements of an array and the keys and the values of a map in the same way;
   * and a leaf of a type and of a widening of it, the wider.
   *
   * @return the union; or the path where neither type widens to the other, with both
   */
  private def union(
      a: DataType,
      b: DataType,
      path: Vector[Step]
  ): Either[(Vector[Step], DataType, DataType), DataType] = (a, b) match {
    case (x: StructType, y: StructType) =>
      val ofY = y.fields.map(f => keyOf(f.name) -> f).toMap
      val inX = x.fields.map(f => keyOf(f.name)).toSet
      val joined =
        x.fields.toVector.foldLeft[Either[(Vector[Step], DataType, DataType), Vector[StructField]]](
          Right(Vector.empty)
        ) { (done, f) =>
          done.flatMap { fields =>
            ofY.get(keyOf(f.name)) match {
              case Some(g) =>
                union(f.dataType, g.dataType, path :+ Step.Field(f.name)).map { t =>
                  fields :+ f.copy(dataType = t, nullable = f.nullable || g.nullable)
                }
              case None => Right(fields :+ f.copy(nullable = true))
            }
          }
        }
      joined.map { fields =>
        StructType(
          fields ++ y.fields.filterNot(g => inX(keyOf(g.name))).map(_.copy(nullable = true))
        )
      }
    case (ArrayType(x, xNulls), ArrayType(y, yNulls)) =>
      union(x, y, path :+ Step.Element).map(ArrayType(_, xNulls || yNulls))
    case (MapType(xk, xv, xNulls), MapType(yk, yv, yNulls)) =>
      for {
        key <- leafUnion(xk, yk, path :+ Step.Key)
        value <- union(xv, yv, path :+ Step.Value)
      } yield MapType(key, value, xNulls || yNulls)
    case _ => leafUnion(a, b, path)
  }

  /** Two types of one leaf, or of a key: the same, or one a widening of the other. */
  private def leafUnion(
      a: DataType,
      b: DataType,
      path: Vector[Step]
  ): Either[(Vector[Step], DataType, DataType), DataType] =
    if (sameType(a, b) || widens(b, a)) Right(a)
    else if (widens(a, b)) Right(b)
    else Left((path, a, b))

  /** The type of a field within a type, by its path; none, if it has no such field. */
  private def typeAt(t: DataType, path: Vector[Step]): Option[DataType] =
    path.foldLeft(Option(t)) {
      case (Some(struct: StructType), Step.Field(name)) =>
        struct.fields.find(f => keyOf(f.name) == keyOf(name)).map(_.dataType)
      case (Some(ArrayType(element, _)), Step.Element) => Some(element)
      case (Some(MapType(key, _, _)), Step.Key) => Some(key)
      case (Some(MapType(_, value, _)), Step.Value) => Some(value)
      case _ => None
    }

  /**
   * The paths of the fields within a type, at any depth, through the elements of an array and
   * the values of a map, in the order of the type: what a part is held to within a column.
   */
  private def fieldsOf(t: DataType, path: Vector[Step] = Vector.empty): Vector[Vector[Step]] =
    t match {
      case struct: StructType =>
        struct.fields.toVector.flatMap { f =>
          val at = path :+ Step.Field(f.name)
          at +: fieldsOf(f.dataType, at)
        }
      case ArrayType(element, _) => fieldsOf(element, path :+ Step.Element)
      case MapType(_, value, _) => fieldsOf(value, path :+ Step.Value)
      case _ => Vector.empty
    }

  /** Each part whose rows each have every column of it, with its keys. */
  private def wholesOf(parts: Vector[Part], reads: Vector[Read]): Vector[(String, Set[String])] = {
    val keys = reads.groupBy(_.part).map { case (part, of) => part -> of.map(_.key).toSet }
    parts.zipWithIndex.collect { case (part: Part.Whole, index) =>
      part.label -> keys.getOrElse(index, Set.empty[String])
    }
  }

  /**
   * What `on_missing_column: fail` holds the parts of a read to: every column of the table as
   * the commit of the rows leaves it, and every field within it (ADR-0027 §2).
   *
   * @param wholes each part whose rows each have every column of it, with the keys of its
   *   columns, in the order of the plan
   * @param inTheBatch the keys of the columns that some part of the read has
   * @param ofEachColumn the parts of each column of the batch, by its key (`Unified.parts`)
   */
  final private case class Unpadded(
      policy: SchemaPolicy,
      wholes: Vector[(String, Set[String])],
      inTheBatch: Set[String],
      ofEachColumn: Map[String, Vector[(String, DataType, Boolean)]]
  ) {

    /**
     * The reasons why the rows of a column of the table, as the commit leaves it, or of a field
     * within it, would be given nothing where their part did not have it; none, under `null`.
     * A part is said once for a field that it lacks with all that is within it.
     *
     * @param target the type of the column as the commit leaves it
     * @param from the part that has it first, for a column that the table does not have yet
     * @param table the type of the column in the table, if the table has it
     */
    def missing(
        column: String,
        target: DataType,
        from: Option[String],
        table: Option[DataType]
    ): Vector[MissingColumn] =
      policy.onMissingColumn match {
        case OnMissingColumn.Null => Vector.empty
        case OnMissingColumn.Fail =>
          val key = keyOf(column)
          val lacking = wholes.collect { case (label, keys) if !keys(key) => label }
          val ofTheColumn = Option.when(lacking.nonEmpty || !inTheBatch(key))(
            MissingColumn(column, lacking, from)
          )
          val parts = ofEachColumn.getOrElse(key, Vector.empty)
          val within = fieldsOf(target).flatMap { path =>
            def above(t: DataType): Boolean = typeAt(t, path.init).isDefined
            val lackingIt = parts.collect {
              case (label, t, true) if typeAt(t, path).isEmpty && above(t) => label
            }
            val inSome = parts.exists { case (_, t, _) => typeAt(t, path).isDefined }
            val underSome = parts.exists { case (_, t, _) => above(t) }
            Option.when(lackingIt.nonEmpty || (!inSome && underSome)) {
              val of =
                if (table.exists(typeAt(_, path).isDefined)) None
                else parts.collectFirst { case (label, t, _) if typeAt(t, path).isDefined => label }
              MissingColumn(column, lackingIt, of, path)
            }
          }
          ofTheColumn.toVector ++ within
      }
  }

  /** The batch that makes its table. */
  private def made(batch: Vector[Unified], held: Unpadded): Either[Vector[Reason], Adjustment] = {
    val missing = batch.flatMap(c => held.missing(c.spelling, c.dataType, Some(c.firstPart), None))
    if (missing.nonEmpty) Left(missing)
    else
      Right(
        Adjustment(
          batch.map(c => Column(c.spelling, c.dataType, c.read)),
          Vector.empty,
          SchemaChange.Unchanged
        )
      )
  }

  /** The batch, against the table that it is written to. */
  private def against(
      batch: Vector[Unified],
      table: StructType,
      policy: SchemaPolicy,
      personal: Map[String, String],
      held: Unpadded
  ): Either[Vector[Reason], Adjustment] = {
    val reasons = Vector.newBuilder[Reason]
    val widened = Vector.newBuilder[SchemaChange.Widening]
    val missing = Vector.newBuilder[String]
    val within = Vector.newBuilder[Within]
    val rescued = Vector.newBuilder[Column]
    // The columns of the source in the table: a name of Silver's that the table has from before
    // it was the engine's is one of them, and is held to the policy as any other.
    val ofTheTable = table.fields.toVector.filter(f => EngineColumns.ofBronze(f.name).isEmpty)
    val byKey = batch.map(c => c.key -> c).toMap

    val kept = ofTheTable.map { field =>
      val column = byKey.get(keyOf(field.name)) match {
        case Some(read) =>
          val compared = new Compared(field.name, read, policy)
          val (target, rescuedOfIt, rescuedPaths) =
            compared(field.dataType, read.dataType, Vector.empty)
          reasons ++= compared.reasons.result()
          val (ofTheColumn, ofItsFields) = compared.widened.result().partition(_.at.path.isEmpty)
          widened ++= ofTheColumn.map(w => SchemaChange.Widening(field.name, w.from, w.to))
          rescuedOfIt.foreach { pruned =>
            personal.get(read.key) match {
              case Some(declared) =>
                val first = rescuedPaths.head
                val dataType = typeAt(read.dataType, first.path).getOrElse(pruned)
                reasons += PersonalRescued(
                  field.name,
                  dataType,
                  read.partHaving(first.path).getOrElse(read.firstPart),
                  declared,
                  first.path
                )
              case None => rescued += Column(field.name, pruned, read.read)
            }
          }
          within += Within(
            compared.added.result(),
            ofItsFields,
            if (personal.contains(read.key)) Vector.empty else rescuedPaths,
            compared.missing.result()
          )
          Column(field.name, target, read.read)
        case None =>
          if (policy.onMissingColumn == OnMissingColumn.Null) missing += field.name
          Column(field.name, field.dataType, Vector.empty)
      }
      reasons ++= held.missing(field.name, column.dataType, None, Some(field.dataType))
      column
    }

    val inTheTable = ofTheTable.map(f => keyOf(f.name)).toSet
    val added = Vector.newBuilder[Column]
    batch.filterNot(c => inTheTable(c.key)).foreach { read =>
      val column = Column(read.spelling, read.dataType, read.read)
      policy.onNewColumn match {
        case OnNewColumn.Add =>
          // A column of the table as the commit leaves it, which each part is held to.
          added += column
          reasons ++= held.missing(read.spelling, read.dataType, Some(read.firstPart), None)
        case OnNewColumn.Rescue =>
          personal.get(read.key) match {
            case Some(declared) =>
              reasons += PersonalRescued(read.spelling, read.dataType, read.firstPart, declared)
            case None => rescued += column
          }
        case OnNewColumn.Fail => reasons += NewColumn(read.spelling, read.dataType, read.firstPart)
      }
    }

    val all = reasons.result()
    if (all.nonEmpty) Left(all)
    else {
      val adds = added.result()
      val rescues = rescued.result()
      val inside = within.result()
      val hasRescuedData =
        table.fields.exists(f => EngineColumns.ofBronze(f.name).contains(EngineColumns.RescuedData))
      Right(
        Adjustment(
          kept ++ adds,
          rescues,
          SchemaChange(
            adds.map(c => StructField(c.name, c.dataType)),
            widened.result(),
            rescues.filterNot(c => inTheTable(keyOf(c.name))).map(_.name),
            missing.result(),
            rescuedData = rescues.nonEmpty && !hasRescuedData,
            Within(
              inside.flatMap(_.added),
              inside.flatMap(_.widened),
              inside.flatMap(_.rescued),
              inside.flatMap(_.missing)
            )
          )
        )
      )
    }
  }

  /**
   * A column of the read against its column of the table, at every depth (ADR-0027 §2): the type
   * that its rows are written of, what of them is rescued, and what is changed or refused, each
   * field by its path.
   *
   * @param column its name in the table
   */
  final private class Compared(column: String, read: Unified, policy: SchemaPolicy) {
    val reasons: mutable.Builder[Reason, Vector[Reason]] = Vector.newBuilder
    val added: mutable.Builder[Within.Added, Vector[Within.Added]] = Vector.newBuilder
    val widened: mutable.Builder[Within.Widened, Vector[Within.Widened]] = Vector.newBuilder
    val missing: mutable.Builder[Inside, Vector[Inside]] = Vector.newBuilder

    /**
     * @return the type of the table, widened and with the fields added, that the rows are
     *   written of; the type of what is rescued of the read, with the leaves that the table does
     *   not have and none other, if there are any; and their paths, both in the order of the read
     */
    def apply(
        table: DataType,
        of: DataType,
        path: Vector[Step]
    ): (DataType, Option[DataType], Vector[Inside]) =
      (table, of) match {
        case _ if sameType(table, of) => (table, None, Vector.empty)
        case (t: StructType, r: StructType) => struct(t, r, path)
        case (ArrayType(te, tNulls), ArrayType(re, rNulls)) =>
          val (element, rescues, paths) = apply(te, re, path :+ Step.Element)
          (ArrayType(element, tNulls || rNulls), rescues.map(ArrayType(_, rNulls)), paths)
        case (MapType(tk, tv, tNulls), MapType(rk, rv, rNulls)) =>
          val key = leaf(tk, rk, path :+ Step.Key)
          val (value, rescues, paths) = apply(tv, rv, path :+ Step.Value)
          (MapType(key, value, tNulls || rNulls), rescues.map(MapType(rk, _, rNulls)), paths)
        case _ => (leaf(table, of, path), None, Vector.empty)
      }

    /**
     * A leaf, or a key: the type of the table, of which a narrower type is cast and is no change;
     * a wider one, widened or refused by the policy; any other, refused. A key is a leaf for
     * `widen`, and any other change of it is refused (ADR-0027 §2).
     */
    private def leaf(table: DataType, of: DataType, path: Vector[Step]): DataType =
      if (sameType(table, of) || widens(of, table)) table
      else if (widens(table, of)) {
        val wider = withNullsOf(table, of)
        policy.onTypeChange match {
          case OnTypeChange.Widen => widened += Within.Widened(Inside(column, path), table, wider)
          case OnTypeChange.Fail =>
            reasons += TypeChanged(column, table, of, read.partWith(path, of), path)
        }
        wider
      } else {
        reasons += Incompatible(column, table, of, read.partWith(path, of), path)
        table
      }

    /**
     * The fields of the table, in its order, each against the field of its name in the read, or
     * missing from it; then the fields of the read that the table does not have, in their order,
     * added, rescued or refused. What is rescued is in the order of the read.
     */
    private def struct(
        table: StructType,
        of: StructType,
        path: Vector[Step]
    ): (DataType, Option[DataType], Vector[Inside]) = {
      val ofTheRead = of.fields.map(f => keyOf(f.name) -> f).toMap
      val kept = table.fields.toVector.map { t =>
        val at = path :+ Step.Field(t.name)
        ofTheRead.get(keyOf(t.name)) match {
          case Some(r) =>
            val (dataType, rescues, paths) = apply(t.dataType, r.dataType, at)
            val field = t.copy(dataType = dataType, nullable = t.nullable || r.nullable)
            keyOf(t.name) -> ((field, rescues.map(StructField(r.name, _)), paths))
          case None =>
            if (policy.onMissingColumn == OnMissingColumn.Null) missing += Inside(column, at)
            keyOf(t.name) -> ((t, None, Vector.empty[Inside]))
        }
      }
      val ofTheTable = kept.toMap
      val addedFields = Vector.newBuilder[StructField]
      // What is rescued, by the fields of the read in their order: of a field of the table, what
      // is rescued within it; of one that the table does not have, the field whole.
      val rescues = of.fields.toVector.flatMap { r =>
        val at = path :+ Step.Field(r.name)
        ofTheTable.get(keyOf(r.name)) match {
          case Some((_, within, paths)) => within.map(_ -> paths).toVector
          case None =>
            policy.onNewColumn match {
              case OnNewColumn.Add =>
                added += Within.Added(Inside(column, at), r.dataType)
                addedFields += r.copy(nullable = true)
                Vector.empty
              case OnNewColumn.Rescue =>
                Vector(StructField(r.name, r.dataType) -> Vector(Inside(column, at)))
              case OnNewColumn.Fail =>
                val part = read.partHaving(at).getOrElse(read.firstPart)
                reasons += NewColumn(column, r.dataType, part, at)
                Vector.empty
            }
        }
      }
      (
        StructType(kept.map(_._2._1) ++ addedFields.result()),
        Option.when(rescues.nonEmpty)(StructType(rescues.map(_._1))),
        rescues.flatMap(_._2)
      )
    }
  }

  /**
   * Whether `to` is a widening of `from` that the engine makes (ADR-0025 §3): those that Delta
   * 4.4.1 makes with every value kept and no feature but type widening (P9.1,
   * `DeltaSchemaContractSpec`). Inside a struct, an array or a map, the shape is the same and
   * one change at least is a widening: the fields of a struct under the same names in the same
   * order, the keys of a map of the same type.
   */
  def widens(from: DataType, to: DataType): Boolean = (from, to) match {
    case (ByteType, ShortType | IntegerType | LongType | DoubleType) => true
    case (ShortType, IntegerType | LongType | DoubleType) => true
    case (IntegerType, LongType | DoubleType) => true
    case (FloatType, DoubleType) => true
    case (ByteType | ShortType | IntegerType, d: DecimalType) => d.precision - d.scale >= 10
    case (LongType, d: DecimalType) => d.precision - d.scale >= 20
    case (f: DecimalType, t: DecimalType) =>
      !sameType(f, t) && t.scale >= f.scale && t.precision - t.scale >= f.precision - f.scale
    case (ArrayType(f, _), ArrayType(t, _)) => widens(f, t)
    case (MapType(fk, fv, _), MapType(tk, tv, _)) => sameType(fk, tk) && widens(fv, tv)
    case (f: StructType, t: StructType) =>
      f.length == t.length &&
      f.fields.zip(t.fields).forall { case (a, b) =>
        a.name == b.name && (sameType(a.dataType, b.dataType) || widens(a.dataType, b.dataType))
      } &&
      f.fields.zip(t.fields).exists { case (a, b) => widens(a.dataType, b.dataType) }
    case _ => false
  }

  /**
   * The wider type of a read, with a null where the table takes one or the read has one: a
   * widening changes types, and never what the table says of the nulls of a field of a struct,
   * an element of an array or a value of a map. Given a widening, whose shape is that of the
   * table (`widens`).
   */
  private def withNullsOf(table: DataType, read: DataType): DataType = (table, read) match {
    case (t: StructType, r: StructType) =>
      StructType(t.fields.zip(r.fields).map { case (tf, rf) =>
        rf.copy(
          dataType = withNullsOf(tf.dataType, rf.dataType),
          nullable = tf.nullable || rf.nullable
        )
      })
    case (ArrayType(te, tn), ArrayType(re, rn)) => ArrayType(withNullsOf(te, re), tn || rn)
    case (MapType(_, tv, tn), MapType(rk, rv, rn)) => MapType(rk, withNullsOf(tv, rv), tn || rn)
    case _ => read
  }

  /**
   * Whether a value of `from` is given the type `to` by a cast with each value in its field.
   * Spark casts a struct by the place of its fields, and not by their names (P9.11e): so only
   * where each struct within it has the fields of the other, by name and in their order, and a
   * cast of a struct to one with a field more is refused. Else the value is to be made again,
   * field by field (ADR-0027 §3).
   */
  def castsByPlace(from: DataType, to: DataType): Boolean = (from, to) match {
    case (f: StructType, t: StructType) =>
      f.length == t.length && f.fields.zip(t.fields).forall { case (a, b) =>
        keyOf(a.name) == keyOf(b.name) && castsByPlace(a.dataType, b.dataType)
      }
    case (ArrayType(f, _), ArrayType(t, _)) => castsByPlace(f, t)
    case (MapType(fk, fv, _), MapType(tk, tv, _)) => castsByPlace(fk, tk) && castsByPlace(fv, tv)
    case (_: StructType | _: ArrayType | _: MapType, _) => false
    case (_, _: StructType | _: ArrayType | _: MapType) => false
    case _ => true
  }

  /** Whether two types are one, whatever they say of nulls and whatever metadata they carry. */
  def sameType(a: DataType, b: DataType): Boolean = (a, b) match {
    case (ArrayType(x, _), ArrayType(y, _)) => sameType(x, y)
    case (MapType(k1, v1, _), MapType(k2, v2, _)) => sameType(k1, k2) && sameType(v1, v2)
    case (s: StructType, t: StructType) =>
      s.length == t.length && s.fields.zip(t.fields).forall { case (x, y) =>
        x.name == y.name && sameType(x.dataType, y.dataType)
      }
    case _ => a == b
  }
}
