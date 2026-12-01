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
  private val RebuildKind = "rebuild"

  /**
   * A rebuild (ADR-0028 §9): all that Bronze has of the source at the version `to`, which takes
   * the place of the rows of the source in Silver.
   *
   * @param from the cursor that the sequence had when the batch was planned; none, for the
   *   first plan of a source and after a reset. It says which of the two rebuilds this is, and
   *   so what it keeps of the rows that it takes the place of (§2, §9)
   */
  final case class Rebuild(to: Long, from: Option[Long], hmacKey: Option[String])
      extends SilverPlan {
    require(to >= 0, s"a table has no version $to")
    require(from.forall(_ < to), s"a batch planned from the version $from reads no further")

    override def json: Json = Json.fromFields(
      Seq(Kind -> Json.fromString(RebuildKind), To -> Json.fromLong(to)) ++
        from.map(Cursor -> Json.fromLong(_)) ++
        hmacKey.map(SilverCursor.HmacKey -> Json.fromString(_))
    )
  }

  /**
   * The plan that a document is.
   *
   * @return why it is none: a document that this version of the engine did not write, or
   *   cannot run
   */
  def of(plan: Json): Either[String, SilverPlan] = {
    val at = plan.hcursor
    at.get[String](Kind).left.map(_ => s"says no $Kind").flatMap {
      case RebuildKind =>
        for {
          to <- SilverCursor
            .versionOf(plan, To)
            .flatMap(
              _.toRight(s"says no version of Bronze ($To)")
            )
          from <- SilverCursor.versionOf(plan, Cursor)
          key <- SilverCursor.hmacKeyOf(plan)
          _ <- Either.cond(to >= 0 && from.forall(_ < to), (), s"reads to $to from $from")
        } yield Rebuild(to, from, key)
      case other => Left(s"is of the kind '$other', which this version of the engine does not run")
    }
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
   * version that its table of Bronze has, and of the key that the run masks with.
   *
   * Every plan is a rebuild here. One with a cursor is the rebuild of a range that cannot be
   * read (ADR-0028 §2): change data is not on in a table of Bronze until its writer turns it
   * on.
   *
   * @param state the state of the sequence; none, before its first batch and after a reset
   * @param head the last version of the table of Bronze; none, where there is no table yet
   * @param hmacKey the fingerprint of the key of the run; none, for a source that masks with
   *   none
   * @return none, for a sequence that has nothing new to read: no table of Bronze, or one that
   *   is where its cursor is
   */
  def next(
      state: Option[SilverCursor],
      head: Option[Long],
      hmacKey: Option[String]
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
        case _ => Right(Some(Rebuild(to, Some(cursor.bronzeVersion), hmacKey)))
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
