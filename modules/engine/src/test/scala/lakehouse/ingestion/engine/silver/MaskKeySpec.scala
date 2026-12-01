package lakehouse.ingestion.engine.silver

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}
import java.util.concurrent.{Callable, Executors}

import scala.jdk.CollectionConverters._

import lakehouse.ingestion.core.config._
import org.scalatest.{EitherValues, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The key of the mask `hmac` (ADR-0028 §11): the text that it makes of a value, held to values
 * that another implementation of HMAC-SHA256 gave; its fingerprint; that it is read where the
 * profile says, and only for a source that masks with it; and that nothing prints it.
 */
final class MaskKeySpec extends AnyFunSuite with Matchers with EitherValues with OptionValues {

  private val Text = "k" * 32
  private val masks = MaskKey.of(new Secret(Text)).value

  private def source(columns: String): Source =
    Source
      .load(
        "shop.orders.yaml",
        s"""id: shop.orders
           |connector: { type: file, path: orders, format: csv }
           |load: { mode: new_files }
           |keys: [order_id]
           |columns: { $columns }
           |targets:
           |  bronze: { table: bronze/shop/orders }
           |  silver: { table: silver/shop/orders }
           |""".stripMargin
      )
      .value
      .value

  private val masked = source("email: { pii: email, silver: { mask: hmac } }")
  private val inTheProfile = Profile.Masks(Some(SecretRef.Env("INGEST_HMAC_KEY")))

  /** A resolver that fails the test if it is asked for anything. */
  private val neverAsked: SecretResolver = reference => fail(s"asked for $reference")

  test("the text of a value is its HMAC-SHA256 with the key, as 64 hexadecimal digits") {
    // By Python's hmac, with the same key and the same texts.
    masks.token("ana@example.com") shouldBe
      "ee715d102aea93a80cf5b2e572a1c65774ea931a0111fe909c21fabc42908c08"
    masks.token("") shouldBe "a4ad8e340e32bf1d916005cb1dc92795148897965e36ae56c0adc357474b5372"
    masks.token("42") shouldBe "09b9733fee8d8c0058bb9267ee6883b71d107741f7dce72efc707782121c7a49"
    // A text is hashed as its bytes of UTF-8.
    masks.token("año") shouldBe "028abfdfa6cc10edf36f7f150f74f0addbde0322ffbec18db749c23ab363531e"
  }

  test("the same value has the same text, and another value or another key has another") {
    masks.token("ana@example.com") shouldBe masks.token("ana@example.com")
    masks.token("ana@example.com") should not be masks.token("Ana@example.com")
    MaskKey.of(new Secret("j" * 32)).value.token("ana@example.com") should not be
      masks.token("ana@example.com")
  }

  test("a key is the bytes of its secret, and 32 of them at least") {
    MaskKey.of(new Secret("k" * 32)).isRight shouldBe true
    MaskKey.of(new Secret("k" * 31)).left.value shouldBe
      "is shorter than 32 bytes, which is the least that a key of HMAC-SHA256 is (RFC 2104): a " +
      "short key is one that can be found"
    MaskKey.of(new Secret("k")).isLeft shouldBe true
    // Bytes, and not characters: sixteen letters of two bytes each are a key.
    MaskKey.of(new Secret("ñ" * 16)).value.token("ana@example.com") shouldBe
      "d3790e727d98ab8d94dc3daa92e5daef3c0d9e1b0a896e66d5adc5e2912c4b6d"
    MaskKey.of(new Secret("ñ" * 15)).isLeft shouldBe true
  }

  test("the fingerprint of a key is the text of a fixed text, and that of no other key") {
    // The text that it is of is part of every fingerprint that was kept: it does not change.
    masks.fingerprint shouldBe "c97df390fc422b2338ed179e6ccf87a4c3caf268036b972f8e8906948ac960a7"
    masks.fingerprint shouldBe MaskKey.of(new Secret(Text)).value.fingerprint
    MaskKey.of(new Secret("j" * 32)).value.fingerprint should not be masks.fingerprint
  }

  test("a key prints as nothing") {
    masks.toString shouldBe "MaskKey(***)"
    s"$masks ${Some(masks)} ${Right(masks)}" should not include Text
  }

  test("a key that goes to a task is the same key there") {
    val bytes = new ByteArrayOutputStream()
    val out = new ObjectOutputStream(bytes)
    out.writeObject(masks)
    out.close()
    val there = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray))
      .readObject()
      .asInstanceOf[MaskKey]

    there.token("ana@example.com") shouldBe masks.token("ana@example.com")
    there.fingerprint shouldBe masks.fingerprint
    there.toString shouldBe "MaskKey(***)"
  }

  test("the threads of a task that share a key give the same texts") {
    val pool = Executors.newFixedThreadPool(8)
    try {
      val values = (1 to 200).map(n => s"value-$n")
      val expected = values.map(masks.token)
      val tasks = (1 to 16).map(_ => (() => values.map(masks.token)): Callable[Seq[String]])

      pool.invokeAll(tasks.asJava).asScala.foreach(_.get() shouldBe expected)
    } finally pool.shutdown()
  }

  test("a source with no column under hmac needs no key, and none is asked for") {
    val plain = source("email: { pii: email }, note: { silver: { mask: redact } }")

    MaskKey.neededBy(plain) shouldBe false
    MaskKey.of(plain, inTheProfile, neverAsked).value shouldBe None
    MaskKey.of(plain, Profile.Masks.Default, neverAsked).value shouldBe None
  }

  test("nor does a source with no table of Silver, whatever its columns say") {
    // No file says so, since a mask with no table of Silver is refused when it is read.
    val bronzeOnly = masked.copy(targets = masked.targets.copy(silver = None))

    MaskKey.neededBy(bronzeOnly) shouldBe false
    MaskKey.of(bronzeOnly, inTheProfile, neverAsked).value shouldBe None
  }

  test("a source with a column under hmac is given the key that the profile says where is") {
    MaskKey.neededBy(masked) shouldBe true
    val read = MaskKey
      .of(masked, inTheProfile, SecretResolver(Map("INGEST_HMAC_KEY" -> Text).get))
      .value
      .value

    read.fingerprint shouldBe masks.fingerprint
  }

  test("a key that cannot be read is said by its reference, and one too short with no secret") {
    MaskKey.of(masked, inTheProfile, SecretResolver(_ => None)).left.value shouldBe
      "masks.hmac_key: cannot read the secret env:INGEST_HMAC_KEY: the variable is not set"

    val short = MaskKey
      .of(masked, inTheProfile, SecretResolver(Map("INGEST_HMAC_KEY" -> "too-short-a-key").get))
      .left
      .value
    short should startWith("masks.hmac_key (env:INGEST_HMAC_KEY) is shorter than 32 bytes")
    short should not include "too-short-a-key"
  }

  test("a profile that says nothing of the key is said so") {
    MaskKey.of(masked, Profile.Masks.Default, neverAsked).left.value shouldBe
      "shop.orders has a column under hmac, and the profile says nothing of masks.hmac_key: " +
      "hmac hashes with a key, and the profile says where it is"
  }
}
