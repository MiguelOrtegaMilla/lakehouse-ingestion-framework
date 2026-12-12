package lakehouse.ingestion.engine.silver

import io.circe.Json

/**
 * The plan of a batch of Silver (ADR-0028 §2), as the write-ahead log of batches keeps it: what
 * of Bronze the batch reads, fixed when it is written down, so that a batch that is run again
 * reads what it was planned to read.
 */
sealed trait SilverPlan {

  /**
   * The version of the table of Bronze up to which the batch reads: where its commit leaves the
   * cursor of its sequence.
   */
  def to: Long

  /**
   * The fingerprint of the key of `hmac` that masks the rows of the batch (`MaskKey.fingerprint`,
   * ADR-0028 §11); none, for a source with no column under `hmac`. It says nothing of the key
   * that the text of a masked value does not.
   */
  def hmacKey: Option[String]

  /** As it is written down. */
  def json: Json

  /** The state that the commit of the batch leaves its sequence in. */
  final def cursor: SilverCursor = SilverCursor(to, hmacKey)
}

object SilverPlan {

  private val Kind = "kind"
  private val To = "to"
  private val Cursor = "cursor"
  private val Why = "why"
  private val RebuildKind = "rebuild"
  private val RangeKind = "range"
  private val ReconcileKind = "reconcile"

  /**
   * How many rows of Bronze the batch of a plan reads, as the log of the table said when the
   * batch was planned (`BronzeRanges`): a field of the document that is beside what the batch
   * reads, and no part of it. A plan that does not say it is of a batch whose rows were not
   * counted, or that was planned before plans said it.
   */
  val BronzeRows = "bronze_rows"

  /** The document of a plan, with the rows of Bronze that its batch reads where they are known. */
  def counted(plan: SilverPlan, bronzeRows: Option[Long]): Json = {
    require(bronzeRows.forall(_ >= 0), s"a batch reads no $bronzeRows rows")
    bronzeRows.fold(plan.json)(rows =>
      plan.json.deepMerge(Json.obj(BronzeRows -> Json.fromLong(rows)))
    )
  }

  /**
   * The rows of Bronze that the plan of a document says its batch reads; none, where it does not
   * say.
   *
   * @return why it is no plan: a count that is no whole number, or less than none
   */
  def bronzeRowsOf(plan: Json): Either[String, Option[Long]] =
    plan.hcursor.downField(BronzeRows).focus.filterNot(_.isNull) match {
      case None => Right(None)
      case Some(value) =>
        value.asNumber
          .flatMap(_.toLong)
          .filter(_ >= 0)
          .map(Some(_))
          .toRight(s"says a number of rows of Bronze that is none ($BronzeRows)")
    }

  /**
   * A rebuild (ADR-0028 §9): all that Bronze has of the source at the version `to`, which takes
   * the place of the rows of the source in Silver.
   *
   * @param from the cursor that the sequence had when the batch was planned; none, for the
   *   first plan of a source and after a reset. It says which of the two rebuilds this is, and
   *   so what it keeps of the rows that it takes the place of (§2, §9)
   * @param why why the range from the cursor was not read as the changes of its versions; none,
   *   for a rebuild with no cursor, and for one planned where every plan was a rebuild (P10.6)
   */
  final case class Rebuild(
      to: Long,
      from: Option[Long],
      hmacKey: Option[String],
      why: Option[Unreadable] = None
  ) extends SilverPlan {
    require(to >= 0, s"a table has no version $to")
    require(from.forall(_ < to), s"a batch planned from the version $from reads no further")
    require(
      from.nonEmpty || why.isEmpty,
      "a rebuild with no cursor has no range that it reads in place of"
    )

    override def json: Json = Json.fromFields(
      Seq(Kind -> Json.fromString(RebuildKind), To -> Json.fromLong(to)) ++
        from.map(Cursor -> Json.fromLong(_)) ++
        why.map(w => Why -> Json.fromString(w.code)) ++
        hmacKey.map(SilverCursor.HmacKey -> Json.fromString(_))
    )
  }

  /**
   * A range (ADR-0028 §2): the changes of the versions of Bronze after the cursor `from`, up to
   * `to`, both of which the batch was planned with, read as the change data of the table.
   */
  final case class Range(from: Long, to: Long, hmacKey: Option[String]) extends SilverPlan {
    require(from >= 0, s"a table has no version $from")
    require(from < to, s"a batch planned from the version $from reads no further than $to")

    override def json: Json = Json.fromFields(
      Seq(
        Kind -> Json.fromString(RangeKind),
        Cursor -> Json.fromLong(from),
        To -> Json.fromLong(to)
      ) ++
        hmacKey.map(SilverCursor.HmacKey -> Json.fromString(_))
    )
  }

  /**
   * A reconciliation of the deletes of the source (ADR-0028 §8): the keys that the source has,
   * read when the batch is run, against the rows that the table has of it. It names no range,
   * and reads nothing of Bronze: run again, it reads the keys again, at the clock of then.
   *
   * @param to the cursor that the sequence had when the batch was planned, where its commit
   *   leaves it: no version of Bronze is read
   */
  final case class Reconcile(to: Long, hmacKey: Option[String]) extends SilverPlan {
    require(to >= 0, s"a table has no version $to")

    override def json: Json = Json.fromFields(
      Seq(Kind -> Json.fromString(ReconcileKind), Cursor -> Json.fromLong(to)) ++
        hmacKey.map(SilverCursor.HmacKey -> Json.fromString(_))
    )
  }

  /**
   * Why the versions of a range of Bronze are not read as change data (ADR-0028 §2): what Delta
   * refuses to read, and what it would read under a name twice. A plan with a cursor whose range
   * is not read is a rebuild that says why.
   *
   * @param code as a plan has it
   * @param text what it is, for a person
   * @param lasting whether it stays until an operator does something to the table: every batch
   *   of the sequence is a rebuild while it does, and its run warns of it. One that does not
   *   passes with the rebuild, whose cursor is past it
   */
  sealed abstract class Unreadable(val code: String, val text: String, val lasting: Boolean)

  object Unreadable {

    /** A column under a name that change data takes, which a table that keeps it cannot have. */
    case object NamedColumn
        extends Unreadable(
          "named_column",
          "the table has a column under a name that change data takes (_change_type, " +
            "_commit_version, _commit_timestamp, case aside), and change data is not turned " +
            "on for it",
          lasting = true
        )

    /** An operator set change data off, which the engine never sets on again. */
    case object ChangeDataOff
        extends Unreadable(
          "change_data_off",
          "change data is set off for the table, as an operator sets it, and the engine does " +
            "not set it on again",
          lasting = true
        )

    /** Change data was not on at every version of the range: turned on after its first, or off. */
    case object ChangeDataNotOn
        extends Unreadable(
          "change_data_not_on",
          "change data was not on for the table at every version of the range: it was turned " +
            "on after the first, or set off within it",
          lasting = false
        )

    /** A column had another type at a version of the range than it has as the range is read. */
    case object TypeChanged
        extends Unreadable(
          "type_changed",
          "a column of the table had another type at a version of the range than it has now: " +
            "it was widened",
          lasting = false
        )

    /** The log no longer keeps a commit of the range. */
    case object LogCleaned
        extends Unreadable(
          "log_cleaned",
          "the log of the table no longer keeps every commit of the range",
          lasting = false
        )

    /**
     * A version that the batch reads is older than what the table keeps the files of a version
     * for, and is not its last: Delta reads no such version, whether a `VACUUM` took its files or
     * not (`BronzeRanges.keepsFilesOf`).
     */
    case object BeyondRetention
        extends Unreadable(
          "beyond_retention",
          "a version that it reads is older than what the table keeps the files of a version " +
            "for (delta.deletedFileRetentionDuration, seven days unless the table says " +
            "otherwise), and Delta reads no version that old but the last of the table",
          lasting = false
        )

    /**
     * A file that the batch reads is of the table no more, and is not on disk. A commit after
     * the one that added it took it away, as a compaction takes away the files that it writes
     * again, and a `VACUUM` deleted it sooner than the table keeps the files of a version for,
     * which only a session that turns the check of Delta off runs (ADR-0031 §4). Its rows are
     * in the table still, in the files that the compaction wrote: the table whole is read
     * (`BronzeRanges`, P11.8 g).
     */
    case object FilesGone
        extends Unreadable(
          "files_gone",
          "a file that it reads is of the table no more, taken away by a commit after the one " +
            "that added it, as a compaction takes away what it writes again, and is not on " +
            "disk: a VACUUM deleted it sooner than the table keeps the files of a version for",
          lasting = false
        )

    val All: Seq[Unreadable] = Seq(
      NamedColumn,
      ChangeDataOff,
      ChangeDataNotOn,
      TypeChanged,
      LogCleaned,
      BeyondRetention,
      FilesGone
    )

    def of(code: String): Option[Unreadable] = All.find(_.code == code)
  }

  /**
   * How a batch keeps the rows that it makes of Bronze while it writes them: decided when the
   * batch is planned, of the rows that its plan counted, and said by its document, beside what
   * the batch reads. A run that finishes the batch keeps them as its plan says, whatever a
   * profile says by then: the two ways cost a batch differently, and write the same.
   *
   * @param code as a plan has it
   */
  sealed abstract class Keeps(val code: String)

  object Keeps {

    /** In the staging of its source, where a run that finishes the batch reads them. */
    case object Staged extends Keeps("staging")

    /** In a copy on the disks of its run: a run that finishes the batch makes them again. */
    case object Local extends Keeps("local")

    val All: Seq[Keeps] = Seq(Staged, Local)

    /**
     * How a batch keeps its rows, with no I/O: staged from `stagingFromRows` rows of Bronze on,
     * and where its rows were not counted, since a batch of any size may be one of those.
     *
     * @param bronzeRows the rows of Bronze that the plan of the batch counted; none, where it
     *   counted none
     * @param stagingFromRows from how many a batch stages them (`silver.staging.from_rows` of
     *   the profile): with 0, every batch
     */
    def of(bronzeRows: Option[Long], stagingFromRows: Long): Keeps =
      if (bronzeRows.exists(_ < stagingFromRows)) Local else Staged
  }

  /** The field of the document of a plan that says how its batch keeps its rows (`Keeps`). */
  val KeepsField = "keeps"

  /** The document of a plan, saying how its batch keeps its rows. */
  def kept(document: Json, keeps: Keeps): Json =
    document.deepMerge(Json.obj(KeepsField -> Json.fromString(keeps.code)))

  /**
   * How the plan of a document says its batch keeps its rows: staged, where it does not say,
   * as every batch was before a plan said it.
   *
   * @return why it is no plan: a way that this version of the engine does not know
   */
  def keepsOf(plan: Json): Either[String, Keeps] =
    plan.hcursor.downField(KeepsField).focus.filterNot(_.isNull) match {
      case None => Right(Keeps.Staged)
      case Some(value) =>
        value.asString
          .flatMap(code => Keeps.All.find(_.code == code))
          .toRight(
            s"keeps its rows in a way that this version of the engine does not know ($KeepsField)"
          )
    }

  /**
   * The plan that a document is.
   *
   * @return why it is none: a document that this version of the engine did not write, or
   *   cannot run
   */
  def of(plan: Json): Either[String, SilverPlan] =
    bronzeRowsOf(plan).flatMap(_ => keepsOf(plan)).flatMap(_ => read(plan))

  private def read(plan: Json): Either[String, SilverPlan] = {
    val at = plan.hcursor
    def to: Either[String, Long] =
      SilverCursor.versionOf(plan, To).flatMap(_.toRight(s"says no version of Bronze ($To)"))
    at.get[String](Kind).left.map(_ => s"says no $Kind").flatMap {
      case RebuildKind =>
        for {
          to <- to
          from <- SilverCursor.versionOf(plan, Cursor)
          why <- whyOf(plan)
          key <- SilverCursor.hmacKeyOf(plan)
          _ <- Either.cond(to >= 0 && from.forall(_ < to), (), s"reads to $to from $from")
          _ <- Either.cond(from.nonEmpty || why.isEmpty, (), s"says $Why with no $Cursor")
        } yield Rebuild(to, from, key, why)
      case RangeKind =>
        for {
          to <- to
          from <- SilverCursor
            .versionOf(plan, Cursor)
            .flatMap(_.toRight(s"says no version of Bronze that it reads from ($Cursor)"))
          key <- SilverCursor.hmacKeyOf(plan)
          _ <- Either.cond(from >= 0 && from < to, (), s"reads to $to from $from")
        } yield Range(from, to, key)
      case ReconcileKind =>
        for {
          cursor <- SilverCursor
            .versionOf(plan, Cursor)
            .flatMap(_.toRight(s"says no version of Bronze that its sequence is at ($Cursor)"))
          key <- SilverCursor.hmacKeyOf(plan)
          _ <- Either.cond(cursor >= 0, (), s"is of a sequence at the version $cursor")
        } yield Reconcile(cursor, key)
      case other => Left(s"is of the kind '$other', which this version of the engine does not run")
    }
  }

  private def whyOf(plan: Json): Either[String, Option[Unreadable]] =
    plan.hcursor.downField(Why).focus.filterNot(_.isNull) match {
      case None => Right(None)
      case Some(value) =>
        value.asString
          .flatMap(Unreadable.of)
          .map(Some(_))
          .toRight(s"has a $Why that this version of the engine does not know")
    }

  /** Why a sequence has no next plan that it may run. */
  sealed trait Refused

  object Refused {

    /**
     * The key of the run is not the one that masked the rows that the sequence has, by its
     * fingerprint (ADR-0028 §13).
     *
     * @param ofTheState the fingerprint that the state of the sequence has
     * @param ofTheRun that of the key that the run would mask with
     */
    final case class KeyIsAnother(ofTheState: String, ofTheRun: String) extends Refused

    /** The cursor is past the last version that the table of Bronze has. */
    final case class BronzeIsBehind(cursor: Long, head: Long) extends Refused
  }

  /**
   * The next plan of a sequence, with no I/O: of where its last batch left it, of the last
   * version that its table of Bronze has, of the key that the run masks with, and of whether a
   * range of the table can be read as change data.
   *
   * A sequence behind Bronze plans the range from its cursor to the last version, where the
   * range can be read, and a rebuild from its cursor that says why where it cannot (ADR-0028
   * §2).
   *
   * @param state the state of the sequence; none, before its first batch and after a reset
   * @param head the last version of the table of Bronze; none, where there is no table yet
   * @param hmacKey the fingerprint of the key of the run; none, for a source that masks with
   *   none
   * @param unreadable why the versions after a cursor, up to a version, cannot be read as change
   *   data; none, where they can. It is asked only where a batch is planned from a cursor
   * @return none, for a sequence that has nothing new to read: no table of Bronze, or one that
   *   is where its cursor is
   */
  def next(
      state: Option[SilverCursor],
      head: Option[Long],
      hmacKey: Option[String],
      unreadable: (Long, Long) => Option[Unreadable]
  ): Either[Refused, Option[SilverPlan]] = (state, head) match {
    case (_, None) => Right(None)
    case (None, Some(to)) => Right(Some(Rebuild(to, None, hmacKey)))
    case (Some(cursor), Some(to)) if cursor.bronzeVersion == to => Right(None)
    case (Some(cursor), Some(to)) if cursor.bronzeVersion > to =>
      Left(Refused.BronzeIsBehind(cursor.bronzeVersion, to))
    case (Some(cursor), Some(to)) =>
      // Where a batch is planned, its rows are to be masked: by the key that masked those that
      // the sequence has, or not at all.
      (cursor.hmacKey, hmacKey) match {
        case (Some(had), Some(has)) if had != has => Left(Refused.KeyIsAnother(had, has))
        case _ =>
          val from = cursor.bronzeVersion
          Right(Some(unreadable(from, to).fold[SilverPlan](Range(from, to, hmacKey)) { why =>
            Rebuild(to, Some(from), hmacKey, Some(why))
          }))
      }
  }

  /**
   * The plan of a reconciliation of a sequence (ADR-0028 §8), with no I/O: of where its last
   * batch left it, and of the key that the run masks with. The keys that are read are masked to
   * be compared with those of the rows that the sequence has: by the key that masked those, or
   * not at all, since under another every row would be one whose key the source does not have.
   *
   * @param state the state of the sequence; none, before its first batch and after a reset
   * @param hmacKey the fingerprint of the key of the run; none, for a source that masks with
   *   none
   * @return none, for a sequence with no state: Silver has no row of the source that a batch
   *   of it left, and there is nothing to reconcile
   */
  def reconciliation(
      state: Option[SilverCursor],
      hmacKey: Option[String]
  ): Either[Refused, Option[Reconcile]] = state match {
    case None => Right(None)
    case Some(cursor) =>
      (cursor.hmacKey, hmacKey) match {
        case (Some(had), Some(has)) if had != has => Left(Refused.KeyIsAnother(had, has))
        case _ => Right(Some(Reconcile(cursor.bronzeVersion, hmacKey)))
      }
  }
}

/**
 * The state of the sequence of Silver of a source (ADR-0028 §2, §11): what the commit of its
 * last batch left, and the next plan starts from.
 *
 * @param bronzeVersion the cursor: the version of the table of Bronze up to which the changes
 *   of the source are in Silver
 * @param hmacKey the fingerprint of the key of `hmac` that masked the rows of its last batch;
 *   none, for a source with no column under `hmac`
 */
final case class SilverCursor(bronzeVersion: Long, hmacKey: Option[String]) {

  /** As the state of a sequence keeps it. */
  def json: Json = Json.fromFields(
    Seq(SilverCursor.BronzeVersion -> Json.fromLong(bronzeVersion)) ++
      hmacKey.map(SilverCursor.HmacKey -> Json.fromString(_))
  )
}

object SilverCursor {

  private val BronzeVersion = "bronze_version"
  private[silver] val HmacKey = "hmac_key_fingerprint"

  /**
   * A version of a table that a document has under a name: a whole number, written as one.
   *
   * @return none, for a document that has nothing there
   */
  private[silver] def versionOf(document: Json, name: String): Either[String, Option[Long]] =
    document.hcursor.downField(name).focus.filterNot(_.isNull) match {
      case None => Right(None)
      case Some(value) =>
        value.asNumber.flatMap(_.toLong).map(Some(_)).toRight(s"has a $name that is no version")
    }

  private[silver] def hmacKeyOf(document: Json): Either[String, Option[String]] =
    document.hcursor
      .get[Option[String]](HmacKey)
      .left
      .map(_ => s"has a $HmacKey that is no text")

  /**
   * The state that a document is.
   *
   * @return why it is none: a state that no batch of Silver left
   */
  def of(state: Json): Either[String, SilverCursor] =
    for {
      version <- versionOf(state, BronzeVersion).flatMap(
        _.toRight(s"says no version of Bronze ($BronzeVersion)")
      )
      key <- hmacKeyOf(state)
    } yield SilverCursor(version, key)
}
