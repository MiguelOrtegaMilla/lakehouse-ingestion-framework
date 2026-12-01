package lakehouse.ingestion.engine.silver

import java.nio.charset.StandardCharsets.UTF_8
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import lakehouse.ingestion.core.config.{ColumnSpec, Profile, Secret, SecretResolver, Source}

/**
 * The key of the mask `hmac` (ADR-0028 §11): what makes of a value the text that Silver keeps
 * in its place, HMAC-SHA256 as lower-case hexadecimal. The same value has the same text
 * wherever it is, so a masked column still joins; and it is personal data still.
 *
 * It prints as nothing, as a `Secret` does. It goes to the tasks of a job inside the function
 * that masks, and is no literal of a plan: it is in no log of Spark and on no page of its UI.
 *
 * @param bytes the key, as its secret is written
 */
final class MaskKey private (bytes: Array[Byte]) extends Serializable {

  /** A `Mac` is of one thread. A task that receives the key makes its own. */
  @transient private lazy val macs: ThreadLocal[Mac] = ThreadLocal.withInitial { () =>
    val mac = Mac.getInstance(MaskKey.Algorithm)
    mac.init(new SecretKeySpec(bytes, MaskKey.Algorithm))
    mac
  }

  /** The text that takes the place of a value: 64 characters, whatever the value. */
  def token(value: String): String = {
    val digest = macs.get().doFinal(value.getBytes(UTF_8))
    val out = new java.lang.StringBuilder(digest.length * 2)
    digest.foreach { byte =>
      out
        .append(Character.forDigit((byte >> 4) & 0xf, 16))
        .append(Character.forDigit(byte & 0xf, 16))
    }
    out.toString
  }

  /**
   * What tells this key from another, and says of it no more than the text of any masked value
   * does: that of a fixed text of the engine's. It is kept with what the key masked, and a run
   * with a key of another fingerprint is refused (ADR-0028 §13).
   */
  def fingerprint: String = token(MaskKey.FingerprintOf)

  override def toString: String = "MaskKey(***)"
}

object MaskKey {

  private val Algorithm = "HmacSHA256"

  /** What RFC 2104 asks of a key: the length of what its hash gives, 32 bytes for SHA-256. */
  val MinBytes = 32

  /** The text that a fingerprint is the token of. Changing it changes every fingerprint. */
  private val FingerprintOf = "lakehouse.ingestion/masks.hmac_key/fingerprint/1"

  /**
   * The key that a secret is: its text, as bytes of UTF-8.
   *
   * @return `Left` says what is wrong, to follow the name of the field, and nothing of the secret
   */
  def of(secret: Secret): Either[String, MaskKey] = {
    val bytes = secret.reveal.getBytes(UTF_8)
    if (bytes.length < MinBytes)
      Left(
        s"is shorter than $MinBytes bytes, which is the least that a key of HMAC-SHA256 is " +
          "(RFC 2104): a short key is one that can be found"
      )
    else Right(new MaskKey(bytes))
  }

  /** Whether a run of the source into Silver masks with the key. */
  def neededBy(source: Source): Boolean =
    source.targets.silver.nonEmpty &&
      source.columns.values.exists(_.mask.contains(ColumnSpec.Mask.Hmac))

  /**
   * The key that a run of a source into Silver masks with, read where the profile says that it
   * is: none for a source with no column under `hmac`, which needs no key and asks for none.
   *
   * It is asked for when a command starts, before anything is read (ADR-0028 §11).
   *
   * @return `Left` says what is wrong, by the name of the field and of its reference, and never
   *   has the secret in it
   */
  def of(
      source: Source,
      masks: Profile.Masks,
      secrets: SecretResolver
  ): Either[String, Option[MaskKey]] =
    if (!neededBy(source)) Right(None)
    else
      masks.hmacKey match {
        case None =>
          Left(
            s"${source.id} has a column under hmac, and the profile says nothing of " +
              "masks.hmac_key: hmac hashes with a key, and the profile says where it is"
          )
        case Some(reference) =>
          secrets
            .resolve(reference)
            .left
            .map(reason => s"masks.hmac_key: $reason")
            .flatMap(of(_).left.map(reason => s"masks.hmac_key ($reference) $reason"))
            .map(Some(_))
      }
}
