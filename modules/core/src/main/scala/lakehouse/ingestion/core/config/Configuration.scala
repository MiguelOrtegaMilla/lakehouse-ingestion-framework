package lakehouse.ingestion.core.config

import java.util.Locale

import cats.data.{Chain, NonEmptyChain}

/**
 * Everything an application is told: where it runs, and what it ingests. It exists only whole
 * and valid: a profile and every source, each valid by itself, and all of them together
 * (ADR-0007: the whole configuration is validated before any data is touched).
 *
 * @param sources by their id
 */
final case class Configuration(profile: Profile, sources: Vector[Source])

object Configuration {

  /**
   * The other sources among `sources` that name the table of Silver of `source`, disabled ones
   * among them: a source that is disabled keeps its rows in the table (ADR-0028 §9). None, for a
   * source with no table of Silver, and for one whose table the configuration gives to it alone,
   * which its rebuild overwrites whole.
   */
  def writingTheSilverOf(source: Source, sources: Seq[Source]): Vector[SourceId] =
    source.targets.silver.toVector.flatMap { silver =>
      sources.toVector
        .filter { other =>
          other.id != source.id && other.targets.silver.exists(_.table == silver.table)
        }
        .map(_.id)
    }

  /**
   * The other sources among `sources` that name the table of Bronze of `source`, disabled ones
   * among them: those whose runs append to it besides its own (ADR-0010). What keeps a vacuum
   * of the table from deleting is a run in flight of any of them (ADR-0034).
   */
  def writingTheBronzeOf(source: Source, sources: Seq[Source]): Vector[SourceId] =
    sources.toVector
      .filter { other =>
        other.id != source.id && other.targets.bronze.table == source.targets.bronze.table
      }
      .map(_.id)

  /** A file of configuration: its name, for the errors, and what is written in it. */
  final case class File(name: String, text: String)

  /**
   * Reads and validates a configuration. Every file is read whatever is wrong in the others, so
   * the errors are those of all of them, and then the rules that are about more than one source
   * are applied to the sources that are valid by themselves.
   *
   * @param kinds the kinds of connector that the application has
   */
  def load(
      profile: File,
      sources: Seq[File],
      kinds: Seq[ConnectorKind] = ConnectorKind.BuiltIn
  ): Either[NonEmptyChain[ConfigError], Loaded[Configuration]] =
    load(Some(profile), sources, Chain.empty, kinds)

  /**
   * As `load`, for files of which some could not be read at all. Those that could are read and
   * validated all the same, so that what is wrong in them is said with what could not be read.
   *
   * @param profile `None` if the file of the profile could not be read
   * @param unread why each file that could not be read was not
   */
  private[config] def load(
      profile: Option[File],
      sources: Seq[File],
      unread: Chain[ConfigError],
      kinds: Seq[ConnectorKind]
  ): Either[NonEmptyChain[ConfigError], Loaded[Configuration]] = {
    val readProfile = profile.map(file => Profile.load(file.name, file.text))
    val readSources =
      sources.sortBy(_.name).map(file => file.name -> Source.load(file.name, file.text, kinds))
    val valid = readSources.collect { case (name, Right(loaded)) => name -> loaded.value }.toVector

    val errors =
      unread ++
        Chain.fromSeq(readProfile.toSeq.flatMap(_.left.toSeq.flatMap(_.toChain.toList))) ++
        Chain.fromSeq(readSources.flatMap(_._2.left.toSeq.flatMap(_.toChain.toList))) ++
        across(valid, readProfile.flatMap(_.toOption).map(_.value))

    (readProfile, NonEmptyChain.fromChain(errors)) match {
      case (Some(Right(loaded)), None) =>
        val warnings = loaded.warnings ++ readSources.flatMap(_._2.toSeq.flatMap(_.warnings))
        Right(Loaded(Configuration(loaded.value, valid.map(_._2).sortBy(_.id.value)), warnings))
      case (_, Some(found)) => Left(found)
      // Not reached: a profile that is missing or not valid has its error among those above.
      case (Some(Left(found)), None) => Left(found)
      case (None, None) =>
        Left(NonEmptyChain.one(ConfigError("the profile", None, "was not read")))
    }
  }

  // -------------------------------------------------------------------------------------------
  // What is about more than one source
  // -------------------------------------------------------------------------------------------

  /** The type that a source says a column has in a table of Silver: in which file, by which field. */
  final private case class Typed(file: String, field: String, kind: SilverType)

  /** A table that a source writes: in which file, by which field, in which layer. */
  final private case class Written(file: String, field: String, layer: String, table: RelativePath)

  /**
   * The errors of sources that are each valid, in the order of their files.
   *
   * @param profile the profile, if it is valid: what is about a source and its profile is said
   *   of a profile that could be read
   */
  private[config] def across(
      sources: Vector[(String, Source)],
      profile: Option[Profile]
  ): Chain[ConfigError] =
    Chain.fromSeq(
      (named(sources) ++ repeated(sources) ++ layers(sources) ++ fanIn(sources) ++
        typed(sources) ++ hidden(sources) ++ exclusive(sources) ++
        profile.toSeq.flatMap(keyed(_, sources)))
        .sortBy(error => (error.file, error.field))
    )

  /** A source is in the file of its name: one file for each, and none to look for. */
  private def named(sources: Vector[(String, Source)]): Seq[ConfigError] =
    sources.collect {
      case (file, source) if baseName(file) != s"${source.id}.yaml" =>
        ConfigError(
          file,
          Some("id"),
          s"is ${source.id}, and a source is in the file of its name, ${source.id}.yaml"
        )
    }

  private def repeated(sources: Vector[(String, Source)]): Seq[ConfigError] =
    sources.groupBy(_._2.id.value).values.filter(_.size > 1).toSeq.flatMap { same =>
      same.map { case (file, source) =>
        ConfigError(
          file,
          Some("id"),
          s"is ${source.id}, which is the id of ${others(file, same.map(_._1))} as well"
        )
      }
    }

  /** A table has one layer, and no table is inside another. */
  private def layers(sources: Vector[(String, Source)]): Seq[ConfigError] = {
    val written = sources.flatMap { case (file, source) =>
      Written(file, "targets.bronze.table", "Bronze", source.targets.bronze.table) +:
        source.targets.silver.toVector.map(silver =>
          Written(file, "targets.silver.table", "Silver", silver.table)
        )
    }
    for {
      one <- written
      other <- written
      // Within one source it is the source's own rule.
      if one.file != other.file
      problem <-
        if (one.table == other.table && one.layer != other.layer)
          Some(
            s"is ${one.table}, which ${other.file} writes as its ${other.layer} table: a table has one layer"
          )
        else if (one.table != other.table && one.table.segments.startsWith(other.table.segments))
          Some(
            s"is ${one.table}, inside ${other.table}, which is a table of ${other.file}: no table is inside another"
          )
        else None
    } yield ConfigError(one.file, Some(one.field), problem)
  }.distinct

  /**
   * A Silver table that several sources merge into (ADR-0010 §3). It is partitioned by the
   * column that separates its writers, the same for all of them, and that column is part of
   * the key of each: a row is found by its key within its partition, so two sources that write
   * at once read parts of the table that do not meet. `_source_id` is the engine's own, and is
   * part of every key without being written in one.
   */
  private def fanIn(sources: Vector[(String, Source)]): Seq[ConfigError] = {
    val merged = for {
      (file, source) <- sources
      silver <- source.targets.silver
    } yield (file, source, silver)

    merged.groupBy(_._3.table).values.filter(_.size > 1).toSeq.flatMap { writers =>
      val files = writers.map(_._1)
      val partitionings = writers.map(_._3.partitionBy).distinct

      writers.flatMap { case (file, source, silver) =>
        def at(field: String, problem: String): ConfigError =
          ConfigError(file, Some(field), problem)
        val table = s"${silver.table} is written by ${others(file, files)} as well"

        if (partitionings.size > 1)
          Seq(
            at(
              "targets.silver.partition_by",
              s"is [${silver.partitionBy.mkString(", ")}], and $table, partitioned another way: a table is partitioned one way"
            )
          )
        else if (silver.partitionBy.isEmpty)
          Seq(
            at(
              "targets.silver.partition_by",
              s"is empty, and $table: a table that several sources merge into is partitioned by " +
                s"the column that separates them, as ${EngineColumns.SourceId} (ADR-0010)"
            )
          )
        else
          silver.partitionBy.zipWithIndex.collect {
            case (column, index)
                if column.value != EngineColumns.SourceId && !source.keys.contains(column) =>
              at(
                s"targets.silver.partition_by[$index]",
                s"is $column, which is not one of keys, and $table: there a row is found by " +
                  "its key within its partition, so the partition is part of the key (ADR-0010)"
              )
          }
      }
    }
  }

  /**
   * The key of `hmac` is the profile's, and a source that masks by it needs the profile to say
   * where it is (ADR-0028 §11). Said of every column that has the mask: the mistake may be the
   * mask, and not the key that is missing.
   */
  private def keyed(profile: Profile, sources: Vector[(String, Source)]): Seq[ConfigError] =
    if (profile.masks.hmacKey.nonEmpty) Nil
    else
      for {
        (file, source) <- sources
        (name, spec) <- source.columns.toSeq
        if spec.mask.contains(ColumnSpec.Mask.Hmac)
      } yield ConfigError(
        file,
        Some(s"columns.$name.silver.mask"),
        "is hmac, and the profile says nothing of masks.hmac_key: hmac hashes with a key, " +
          "which is in no file, and the profile says where it is"
      )

  /**
   * A column of a Silver table that several sources merge into has one type (ADR-0028 §11): a
   * table has one schema, and no write of the rows of one source gives it another. A column is
   * the same column by its name in Silver (`SilverName`), and its type is what its source says
   * of it: text under `hmac`, and otherwise the type that it declares. A column of which a
   * source says neither has the type of Bronze, which a run sees. The format is each source's
   * own: two that write their dates in two ways give one column of dates.
   */
  private def typed(sources: Vector[(String, Source)]): Seq[ConfigError] = {
    val said = for {
      (file, source) <- sources
      silver <- source.targets.silver.toSeq
      (name, spec) <- source.columns.toSeq
      kind <- spec.inTheTable
    } yield (silver.table, SilverName.of(name)) -> Typed(
      file,
      s"columns.$name.silver.${if (spec.mask.contains(ColumnSpec.Mask.Hmac)) "mask" else "type"}",
      kind
    )

    said.groupMap(_._1)(_._2).toSeq.flatMap { case ((table, _), ofOne) =>
      ofOne.flatMap { mine =>
        ofOne
          .filter(theirs => theirs.file != mine.file && theirs.kind != mine.kind)
          .sortBy(_.file)
          .headOption
          .map { theirs =>
            val mask = mine.field.endsWith(".mask")
            ConfigError(
              mine.file,
              Some(mine.field),
              s"is ${if (mask) "hmac, which makes the column text" else mine.kind.name}, and " +
                s"$table is written by ${theirs.file} as well, where the column is " +
                s"${theirs.kind} (${theirs.field}): a column of a table has one type"
            )
          }
      }
    }
  }

  /**
   * A table keeps statistics of no column that a source that writes it says is of a person, or
   * hides (ADR-0035). What a table says that it keeps statistics of is of the table: each source
   * adds the columns that it wants to what the table says, and the least and the greatest value
   * of a column are then in the log for every file, those of the rows of the other sources
   * among them. So a source may not want them of a column that another source of the same table
   * says is of a person (`pii`) or hides in Silver (`silver.mask`): by saying so
   * (`columns.<name>.statistics`), or by having the column as a key or as its watermark, which
   * a table keeps statistics of unless the source itself says that it is of a person.
   *
   * A column is the same column of a table of Bronze by its name, case aside, and of a table of
   * Silver by its name there (`SilverName`). A source that says so of its own column is held to
   * its own rule (`Source`), and keeps no statistics of it.
   */
  private def hidden(sources: Vector[(String, Source)]): Seq[ConfigError] = {
    // Each table that a source writes, with the name that a column of the source has in it.
    def tablesOf(source: Source): Seq[(RelativePath, String => String)] =
      Seq(source.targets.bronze.table -> ((name: String) => name.toLowerCase(Locale.ROOT))) ++
        source.targets.silver.toSeq.map { silver =>
          silver.table -> ((name: String) => SilverName.of(name).toLowerCase(Locale.ROOT))
        }

    val personal = (for {
      (file, source) <- sources
      (table, named) <- tablesOf(source)
      (name, spec) <- source.columns.toSeq if spec.personal
    } yield (table, named(name)) -> Hidden(
      file,
      s"columns.$name.${if (spec.pii.nonEmpty) "pii" else "silver.mask"}"
    )).groupMap(_._1)(_._2)

    val errors = for {
      (file, source) <- sources
      own = source.columns.collect {
        case (name, spec) if spec.personal => name.toLowerCase(Locale.ROOT)
      }.toSet
      (field, name, how) <- wanted(source) if !own(name.toLowerCase(Locale.ROOT))
      (table, named) <- tablesOf(source)
      theirs <- personal
        .getOrElse((table, named(name)), Nil)
        .filter(_.file != file)
        .sortBy(_.file)
        .headOption
    } yield ConfigError(
      file,
      Some(field),
      s"$how, and $table is written by ${theirs.file} as well, where the column is of a " +
        s"person, or hidden (${theirs.field}): a table keeps the statistics of a column for the rows of " +
        "every source that writes it, as they are, in its log. " +
        (if (field.endsWith(".statistics")) "Take it away"
         else s"Say that the column is of a person here too (columns.$name.pii)") +
        ", and the table keeps none of the column"
    )
    // Once for a column that the two sources share in both of their tables: by the first.
    errors.distinctBy(error => (error.file, error.field)).toSeq
  }

  /** A column that a source says is of a person: in which file, by which field. */
  final private case class Hidden(file: String, field: String)

  /**
   * The columns that the tables of a source keep statistics of because of what the source says:
   * the field that says it, the column, and how the error of the field starts.
   */
  private def wanted(source: Source): Seq[(String, String, String)] = {
    val keys = source.keys.map { key =>
      ("keys", key.value, s"has ${key.value}, which the tables of the source keep statistics of")
    }
    val watermark = source.load match {
      case Load.Incremental(watermark, _) =>
        Seq(
          (
            "load.watermark.column",
            watermark.column.value,
            s"is ${watermark.column.value}, which the tables of the source keep statistics of"
          )
        )
      case _ => Nil
    }
    val said = source.columns.toSeq.sortBy(_._1).collect {
      case (name, spec) if spec.statistics => (s"columns.$name.statistics", name, "is true")
    }
    keys ++ watermark ++ said
  }

  /**
   * A place that a source has to itself (`ConnectorConfig.exclusive`) is read by one source of
   * its kind: two that read one directory of the landing zone would each ingest its files, into
   * two tables or twice into one. Disabled sources too, as every rule here: a configuration is
   * valid whole, and a source is enabled by a change that validation sees alone.
   */
  private def exclusive(sources: Vector[(String, Source)]): Seq[ConfigError] = {
    val claims = for {
      (file, source) <- sources
      (field, place) <- source.connector.exclusive
    } yield (file, source.connector.kind, field, place)

    claims.groupBy { case (_, kind, field, place) => (kind, field, place) }.toSeq.flatMap {
      case ((kind, field, place), same) if same.size > 1 =>
        val files = same.map(_._1)
        files.map { file =>
          ConfigError(
            file,
            Some(s"connector.$field"),
            s"is $place, which is the $field of ${others(file, files)} as well: two $kind " +
              s"sources of one $field would each ingest what is there, into two tables or twice into one"
          )
        }
      case _ => Nil
    }
  }

  private def baseName(file: String): String = file.substring(file.lastIndexOf('/') + 1)

  private def others(file: String, all: Seq[String]): String =
    all.filterNot(_ == file).sorted.mkString(", ")
}
