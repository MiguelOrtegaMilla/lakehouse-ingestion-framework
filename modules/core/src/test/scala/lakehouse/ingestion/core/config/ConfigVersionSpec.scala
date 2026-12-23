package lakehouse.ingestion.core.config

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.security.MessageDigest

import scala.jdk.CollectionConverters._
import scala.util.Using

import io.circe.Json
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The version of a configuration (ADR-0007): one hash for one configuration, however it was
 * written; a content that is the configuration, and no secret; and the changes that what is
 * already ingested cannot follow.
 */
final class ConfigVersionSpec extends AnyFunSuite with Matchers with EitherValues {

  private val ProfileText =
    """lake: { uri: "file:///data/lake", deployment: single-machine }
      |landing: { root: "file:///data/landing" }
      |databases:
      |  control:
      |    url: "jdbc:postgresql://localhost:5432/ingestion_control"
      |    user: ingest_control
      |    password: { secretRef: "env:INGEST_CONTROL_PASSWORD" }
      |    tls: { mode: disable }
      |  coordination:
      |    url: "jdbc:postgresql://localhost:5432/ingestion_control"
      |    user: ingest_coordination
      |    password: { secretRef: "env:INGEST_COORDINATION_PASSWORD" }
      |    tls: { mode: disable }
      |spark: { master: "local[2]" }
      |""".stripMargin

  private val SourceText =
    """id: sales.orders
      |connector:
      |  type: jdbc
      |  connection:
      |    url: "jdbc:postgresql://localhost:5432/sales"
      |    user: sales_ro
      |    password: { secretRef: "env:SALES_RO_PASSWORD" }
      |    tls: { mode: disable }
      |  table: public.orders
      |load:
      |  mode: incremental
      |  watermark: { column: updated_at, lookback: 10m }
      |keys: [order_id]
      |targets:
      |  bronze: { table: bronze/sales/orders }
      |  silver: { table: silver/sales/orders, partition_by: [order_day] }
      |""".stripMargin

  private def profile(text: String): Profile = Profile.load("profile.yaml", text).value.value
  private def source(text: String): Source = Source.load("source.yaml", text).value.value
  private def version(source: String = SourceText, profile: String = ProfileText): ConfigVersion =
    ConfigVersion.of(this.profile(profile), this.source(source))

  /** The text with one piece of it written another way. */
  private def changed(text: String, piece: String, to: String): String = {
    text should include(piece)
    text.replace(piece, to)
  }

  test("the hash is the SHA-256 of the content, written one way") {
    val v = version()

    v.hash should fullyMatch regex "[0-9a-f]{64}"
    v.hash shouldBe MessageDigest
      .getInstance("SHA-256")
      .digest(v.text.getBytes(UTF_8))
      .map(byte => f"$byte%02x")
      .mkString
    // Keys in order, no space, and nothing that is null.
    v.text should startWith("""{"profile":{"databases":{"control":{"password":{"secretRef":""")
    v.text should not include "null,"
    v.text should not include ": "
    v.content.hcursor.downField("schema_version").as[Int] shouldBe Right(
      ConfigVersion.SchemaVersion
    )
  }

  test("a content that is read back has the hash it was stored under, however it is written") {
    val v = version()
    ConfigVersion.hashOf(v.content) shouldBe v.hash
    // As a database gives it back: other spaces, the keys in another order.
    val readBack = io.circe.Json.fromJsonObject(
      io.circe.JsonObject.fromIterable(v.content.asObject.get.toList.reverse)
    )
    readBack.spaces2 should not be v.text
    ConfigVersion.hashOf(readBack) shouldBe v.hash
    ConfigVersion.hashOf(
      v.content.mapObject(_.add("extra", io.circe.Json.True))
    ) should not be v.hash
  }

  test("this configuration has this hash, until the way it is written down changes") {
    // The hash of every snapshot that is stored depends on how a configuration is written
    // down here. If this fails because what was there is written another way, a field under
    // another name or a value in another form, SchemaVersion goes up with it. If it fails
    // because a field was added, with its default, the hash here changes and nothing else: such
    // a field changes every hash when the application is upgraded, and the version of the
    // application that a run records tells that apart (ADR-0007). `leases.ttl` was one (P4.5).
    // So is a default that changes: the statement timeout of a source, 10s to 30m (P6.3).
    // And `connector.text_columns` of a JDBC source, which is empty unless it is said (P6.6).
    version().hash shouldBe "e6c0e5013bcfcff57979f7c307ef0630ab8f9f02834f3bbd8ee40575fe239204"
  }

  test("a file source that admits no codec keeps its hash, and one that admits some says which") {
    val files =
      """id: sales.returns
        |connector: { type: file, path: sales/returns, format: csv }
        |load: { mode: new_files }
        |targets:
        |  bronze: { table: bronze/sales/returns }
        |""".stripMargin
    def said(codecs: String): String =
      changed(files, "format: csv }", s"format: csv, admit_codecs: $codecs }")

    // Its hash before connector.admit_codecs was a field (P12.5): no source admitted any.
    version(files).hash shouldBe "a3dead5fa224e8a2e18d03c498de9242dec4979014d1a996dd99f127fda5ea42"
    version(said("[]")).hash shouldBe version(files).hash
    // Which it admits is what it reads, and the runs made under it are told apart; in whatever
    // order they are said.
    version(said("[lz4]")).hash should not be version(files).hash
    version(said("[snappy, lz4]")).hash shouldBe version(said("[lz4, snappy]")).hash
    source(
      version(said("[snappy, lz4]")).content.hcursor
        .downField("source")
        .focus
        .getOrElse(fail())
        .noSpaces
    ).connector.asInstanceOf[FileConnectorConfig].admitCodecs shouldBe
      Set(FileConnectorConfig.Codec.Lz4, FileConnectorConfig.Codec.Snappy)
  }

  test("a file source that says nothing of a file that cannot be read keeps its hash") {
    val files =
      """id: sales.returns
        |connector: { type: file, path: sales/returns, format: csv }
        |load: { mode: new_files }
        |targets:
        |  bronze: { table: bronze/sales/returns }
        |""".stripMargin
    def said(policy: String): String =
      changed(files, "format: csv }", s"format: csv, on_unreadable_file: $policy }")

    // Its hash before connector.on_unreadable_file was a field (P8.7b), and with `fail`, which
    // is what every source did then: no snapshot of it is taken for one of a new configuration.
    version(files).hash shouldBe "a3dead5fa224e8a2e18d03c498de9242dec4979014d1a996dd99f127fda5ea42"
    version(said("fail")).hash shouldBe version(files).hash
    version(said("fail")).content.hcursor
      .downField("source")
      .downField("connector")
      .downField("on_unreadable_file")
      .focus shouldBe None
    // `skip` changes what the source ingests, and the runs made under it are told apart.
    version(said("skip")).hash should not be version(files).hash
    source(
      version(said("skip")).content.hcursor.downField("source").focus.getOrElse(fail()).noSpaces
    ).connector.asInstanceOf[FileConnectorConfig].onUnreadableFile shouldBe
      FileConnectorConfig.OnUnreadableFile.Skip
  }

  test("a source of CSV that says nothing of its dialect, or says the default, keeps its hash") {
    val files =
      """id: sales.returns
        |connector: { type: file, path: sales/returns, format: csv }
        |load: { mode: new_files }
        |targets:
        |  bronze: { table: bronze/sales/returns }
        |""".stripMargin
    def said(dialect: String): String =
      changed(files, "format: csv }", s"format: csv, csv: { $dialect } }")
    def stored(text: String): Option[Json] =
      version(text).content.hcursor
        .downField("source")
        .downField("connector")
        .downField("csv")
        .focus

    // The hash that it had before connector.csv was a field (P8.9b), as P8.7b pinned it.
    version(files).hash shouldBe "a3dead5fa224e8a2e18d03c498de9242dec4979014d1a996dd99f127fda5ea42"
    version(said("")).hash shouldBe version(files).hash
    version(said("""delimiter: ",", quote: "\"", escape: "\"", encoding: utf-8""")).hash shouldBe
      version(files).hash
    stored(said("")) shouldBe None

    // Each field that is not the default changes it, and the dialect is stored whole.
    Seq("""delimiter: ";"""", """quote: "'"""", """escape: "\\"""", "encoding: windows-1252")
      .foreach { field =>
        withClue(field)(version(said(field)).hash should not be version(files).hash)
      }
    stored(said("""delimiter: ";", encoding: iso-8859-1""")) shouldBe Some(
      Json.obj(
        "delimiter" -> Json.fromString(";"),
        "quote" -> Json.fromString("\""),
        "escape" -> Json.fromString("\""),
        "encoding" -> Json.fromString("ISO-8859-1")
      )
    )
    val readBack = source(
      version(said("""delimiter: ";"""")).content.hcursor.downField("source").focus.get.noSpaces
    ).connector.asInstanceOf[FileConnectorConfig]
    readBack.csv.delimiter shouldBe ';'
    // Bronze keeps text of CSV, whatever its dialect (ADR-0008): no change that it cannot follow.
    ConfigVersion.breakingChanges(
      version(files).content,
      version(said("""delimiter: ";""""))
    ) shouldBe
      empty
  }

  test("a configuration that says nothing of what Silver added to it keeps its hash") {
    // Which columns Silver takes (P10.3): `all` is what every source did, and is not written.
    val all =
      changed(
        SourceText,
        "partition_by: [order_day] }",
        "partition_by: [order_day], columns: all }"
      )
    val declared = changed(
      SourceText,
      "partition_by: [order_day] }",
      "partition_by: [order_day], columns: declared }"
    ) + "columns:\n  order_day: {}\n"
    def taken(v: ConfigVersion): Option[Json] =
      v.content.hcursor
        .downField("source")
        .downField("targets")
        .downField("silver")
        .downField("columns")
        .focus

    version(all).hash shouldBe version().hash
    taken(version(all)) shouldBe None
    taken(version(declared)) shouldBe Some(Json.fromString("declared"))

    // The key of hmac: a profile with none, or with a section that says nothing, is as it was.
    val keyed = ProfileText + "masks: { hmac_key: { secretRef: \"env:INGEST_HMAC_KEY\" } }\n"
    version(profile = ProfileText + "masks: {}\n").hash shouldBe version().hash
    version().text should not include "masks"
    version(profile = keyed).hash should not be version().hash
    version(profile = keyed).text should
      include(""""masks":{"hmac_key":{"secretRef":"env:INGEST_HMAC_KEY"}}""")

    // A column with a mask and no type is written as it was before a column had a type: the
    // content of the configuration whose hash is held above, with the column and nothing else.
    val masked = version(SourceText + "columns:\n  email: { pii: email, silver: { mask: hmac } }\n")
    val unsaid = """"columns":{}"""
    version().text.split(java.util.regex.Pattern.quote(unsaid), -1) should have length 2
    masked.text shouldBe version().text.replace(
      unsaid,
      """"columns":{"email":{"pii":"email","silver":{"mask":"hmac"}}}"""
    )
  }

  test("what a source says of its columns in Silver is in the content, and read back as it was") {
    val text = changed(
      SourceText,
      "partition_by: [order_day] }",
      "partition_by: [order_day], columns: declared }"
    ) +
      """columns:
        |  order_day: { silver: { type: date, format: dd/MM/yyyy } }
        |  amount: { silver: { type: "decimal(12, 2)" } }
        |  placed_at: { silver: { type: timestamp, format: "yyyy-MM-dd'T'HH:mm:ss.SSSXXX" } }
        |  email: { pii: email, silver: { mask: hmac, type: string } }
        |  note: {}
        |""".stripMargin
    val keyed = ProfileText + "masks: { hmac_key: { secretRef: \"file:/run/secrets/hmac_key\" } }\n"
    val v = version(text, keyed)
    def part(name: String): String =
      v.content.hcursor.downField(name).focus.map(_.noSpaces).getOrElse(fail(name))

    val read = source(part("source"))
    read shouldBe source(text)
    profile(part("profile")) shouldBe profile(keyed)
    ConfigVersion.of(profile(part("profile")), read).hash shouldBe v.hash

    // As it is hashed, with its keys in order: a type is written one way.
    v.text should include(""""amount":{"silver":{"type":"decimal(12,2)"}}""")
    v.text should include(""""order_day":{"silver":{"format":"dd/MM/yyyy","type":"date"}}""")
    v.text should include(""""email":{"pii":"email","silver":{"mask":"hmac","type":"string"}}""")
    v.text should include(""""note":{}""")
    v.text should include(""""columns":"declared"""")
    // Where the key is, and nothing of the key.
    v.text should include(""""masks":{"hmac_key":{"secretRef":"file:/run/secrets/hmac_key"}}""")
  }

  test("two files that say the same have one hash, however they say it") {
    val reordered =
      """targets:
        |  silver: { partition_by: [order_day], table: silver/sales/orders }
        |  bronze: { table: bronze/sales/orders }
        |
        |# What tells one order from another.
        |keys:
        |  - order_id
        |load:
        |  watermark:
        |    lookback: 600s          # ten minutes
        |    column: "updated_at"
        |  mode: incremental
        |connector:
        |  table: public.orders
        |  connection:
        |    tls: { mode: disable }
        |    password: { secretRef: "env:SALES_RO_PASSWORD" }
        |    user: sales_ro
        |    url: "jdbc:postgresql://localhost:5432/sales"
        |  type: jdbc
        |id: sales.orders
        |""".stripMargin
    version(reordered).hash shouldBe version().hash

    // What a file leaves out is what it would say by default.
    val spelledOut = SourceText +
      """enabled: true
        |schema: { on_new_column: add, on_missing_column: "null", on_type_change: fail, renames: {} }
        |quality: { max_rejected_ratio: 0 }
        |columns: {}
        |""".stripMargin
    version(spelledOut).hash shouldBe version().hash
    version(
      changed(SourceText, "lookback: 10m", "lookback: 10m, safety_margin: 0s")
    ).hash shouldBe version().hash
    version(
      changed(
        SourceText,
        "tls: { mode: disable }",
        "tls: { mode: disable }\n    timeouts: { connect: 5s, statement: 30m }"
      )
    ).hash shouldBe version().hash

    // A moment is stored in UTC, however its file writes it.
    def started(at: String): String =
      changed(SourceText, "lookback: 10m", s"lookback: 10m, start: $at")
    version(started("\"2026-01-01T01:00:00+01:00\"")).hash shouldBe
      version(started("2026-01-01T00:00:00Z")).hash
    version(started("2026-01-01T00:00:00.000000Z")).hash shouldBe
      version(started("2026-01-01T00:00:00Z")).hash

    val profileSpelledOut = changed(
      ProfileText,
      "deployment: single-machine }",
      "deployment: single-machine, shared_filesystem: false }"
    ) +
      "retries: { budget: 120s, first_backoff: 1000ms, max_backoff: 30s }\n"
    version(profile = profileSpelledOut).hash shouldBe version().hash
    version(profile =
      changed(ProfileText, "file:///data/lake", "file:///data/lake/")
    ).hash shouldBe version().hash
  }

  test("a configuration that says something else has another hash") {
    val base = version().hash
    val other = Seq(
      version(changed(SourceText, "keys: [order_id]", "keys: [order_id, line]")),
      version(changed(SourceText, "column: updated_at", "column: modified_at")),
      version(changed(SourceText, "lookback: 10m", "lookback: 11m")),
      version(changed(SourceText, "lookback: 10m", "lookback: 10m, start: 2026-01-01T00:00:00Z")),
      version(changed(SourceText, "table: public.orders", "table: public.orders_v2")),
      version(changed(SourceText, "env:SALES_RO_PASSWORD", "env:SALES_RO_PASSWORD_2")),
      version(SourceText + "enabled: false\n"),
      version(SourceText + "owner: team-sales\n"),
      version(SourceText + "quality: { max_rejected_ratio: 0.01 }\n"),
      version(profile = changed(ProfileText, "file:///data/lake", "file:///data/lake2")),
      version(profile = ProfileText + "retries: { budget: 3m }\n"),
      version(profile = changed(ProfileText, "local[2]", "local[4]"))
    ).map(_.hash)

    other.foreach(_ should not be base)
    other.distinct should have size other.size.toLong
  }

  test("the content is the configuration: read back, it is the same profile and the same source") {
    val v = version(
      changed(
        SourceText,
        "lookback: 10m",
        "lookback: 10m, start: \"2026-01-01T01:00:00.123456+01:00\""
      ) +
        "owner: team-sales\ncolumns:\n  email: { pii: email, silver: { mask: hmac } }\ndeletes: { strategy: deleted_flag, column: is_deleted }\nfreshness_sla: 2h\n"
    )
    def part(name: String): String =
      v.content.hcursor.downField(name).focus.map(_.noSpaces).getOrElse(fail(name))

    profile(part("profile")) shouldBe profile(ProfileText)
    val read = source(part("source"))
    ConfigVersion.of(profile(part("profile")), read).hash shouldBe v.hash
    read.columns.toMap shouldBe Map(
      "email" -> ColumnSpec(Some("email"), Some(ColumnSpec.Mask.Hmac))
    )
    part("source") should include(""""start":"2026-01-01T00:00:00.123456Z"""")
  }

  test("the old names of renames are kept as the source writes them, and read back as they were") {
    val names = Seq(
      "a\"b",
      "it's",
      "t`ick",
      "a.b",
      "x--y",
      "p/*q",
      "'; DROP TABLE canary; --",
      "ñandú",
      "n\u0303andu\u0301",
      "a|b",
      "a\\b",
      "tab\there",
      "line\nfeed"
    )
    val renames = Json.obj(names.zipWithIndex.map { case (name, i) =>
      name -> Json.fromString(s"c$i")
    }: _*)
    val v = version(SourceText + s"schema: { renames: ${renames.noSpaces} }\n")
    val written =
      v.content.hcursor.downField("source").focus.map(_.noSpaces).getOrElse(fail("source"))
    val read = source(written)
    read.schema.renames.keySet shouldBe names.toSet
    ConfigVersion.of(profile(ProfileText), read).hash shouldBe v.hash
    // As JSON, which escapes what a line cannot have: the content has no line break of a name.
    written should not include "\n"
    written should include("\"line\\nfeed\":\"c12\"")
  }

  test("every configuration of the repository and of the corpus reads back as itself") {
    val repository = Iterator
      .iterate(Paths.get("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .find(dir => Files.isDirectory(dir.resolve("conf/sources")))
      .getOrElse(fail("conf/sources was not found above the working directory"))
    val corpus = Paths.get(getClass.getResource("/configurations/profile.yaml").toURI).getParent
    def read(file: Path): String = new String(Files.readAllBytes(file), UTF_8)
    def yamlIn(directory: Path): Seq[Path] =
      Using.resource(Files.walk(directory))(
        _.iterator.asScala.filter(_.toString.endsWith(".yaml")).toList
      )

    val example = profile(read(repository.resolve("conf/app/local.example.yaml")))
    // A case of the corpus has its sources in `sources/`, and may have a profile of its own.
    val ofTheCorpus =
      yamlIn(corpus.resolve("valid")).filter(_.getParent.getFileName.toString == "sources")
    val sources = (yamlIn(repository.resolve("conf/sources")) ++ ofTheCorpus)
      .map(file => source(read(file)))
    sources.size should be >= 9

    sources.foreach { original =>
      withClue(original.id) {
        val v = ConfigVersion.of(example, original)
        val content = v.content.hcursor
        val again =
          Source.load("snapshot", content.downField("source").focus.get.noSpaces).value.value

        again shouldBe original
        Profile
          .load("snapshot", content.downField("profile").focus.get.noSpaces)
          .value
          .value shouldBe example
      }
    }
  }

  test("the content has where each secret is, and never a secret") {
    val v = version()
    // The secrets as a running application would have them.
    val resolver = SecretResolver(
      Map(
        "SALES_RO_PASSWORD" -> "hunter2-sales",
        "INGEST_CONTROL_PASSWORD" -> "hunter2-control",
        "INGEST_COORDINATION_PASSWORD" -> "hunter2-coordination"
      ).get
    )
    val secrets =
      Seq("SALES_RO_PASSWORD", "INGEST_CONTROL_PASSWORD", "INGEST_COORDINATION_PASSWORD")
        .map(name => resolver.resolve(SecretRef.Env(name)).value.reveal)

    secrets.foreach(secret => v.text should not include secret)
    v.text should include(""""password":{"secretRef":"env:SALES_RO_PASSWORD"}""")
    v.text should include(""""password":{"secretRef":"env:INGEST_COORDINATION_PASSWORD"}""")
  }

  private def breaking(now: ConfigVersion, last: ConfigVersion = version()): Seq[String] =
    ConfigVersion.breakingChanges(last.content, now).map(_.message)

  test("a source that did not change, or changed what can change, can run on") {
    breaking(version()) shouldBe empty
    Seq(
      version(
        SourceText + "owner: team-sales\nenabled: false\nquality: { max_rejected_ratio: 0.05 }\nfreshness_sla: 1h\n"
      ),
      version(changed(SourceText, "lookback: 10m", "lookback: 1h")),
      // Where a source with no watermark starts: one that has a watermark goes on from it.
      version(changed(SourceText, "lookback: 10m", "lookback: 10m, start: 2026-01-01T00:00:00Z")),
      version(changed(SourceText, "lookback: 10m", "lookback: 10m, safety_margin: 5m")),
      // How the database is reached, not which database it is.
      version(changed(SourceText, "env:SALES_RO_PASSWORD", "file:/run/secrets/sales_ro")),
      version(changed(SourceText, "user: sales_ro", "user: sales_reader")),
      version(
        changed(
          SourceText,
          "tls: { mode: disable }",
          "tls: { mode: disable }\n    timeouts: { connect: 2s, statement: 1m }"
        )
      ),
      version(
        SourceText + "schema: { on_new_column: rescue }\ncolumns:\n  email: { pii: email }\n"
      ),
      version(profile = ProfileText + "retries: { budget: 5m }\n"),
      version(profile = changed(ProfileText, "local[2]", "local[4]")),
      version(profile = changed(ProfileText, "file:///data/landing", "file:///data/landing2"))
    ).foreach(now => breaking(now) shouldBe empty)
  }

  test("a start that moves, or goes, is no breaking change: no watermark is counted from it") {
    def started(at: String): ConfigVersion =
      version(changed(SourceText, "lookback: 10m", s"lookback: 10m, start: $at"))
    val january = started("2026-01-01T00:00:00Z")
    breaking(started("2025-01-01T00:00:00Z"), last = january) shouldBe empty
    breaking(started("2027-01-01T00:00:00Z"), last = january) shouldBe empty
    breaking(version(), last = january) shouldBe empty
  }

  test("how a compaction waits for its writers changes the hash, and breaks nothing") {
    def compacting(compaction: String): String = ProfileText + s"compaction: $compaction\n"
    val slower = compacting("{ attempts_without_lease: 5, lease_hold: 1h }")

    // The profiles of before the fields, and one that says their defaults, keep their hash.
    version().text should not include "compaction"
    version(profile = compacting("{}")).hash shouldBe version().hash
    version(
      profile = compacting("{ attempts_without_lease: 3, lease_wait: 5m, lease_hold: 15m }")
    ).hash shouldBe version().hash

    // Another value is another configuration, which a run records, with each of the three.
    version(profile = slower).hash should not be version().hash
    version(profile = slower).text should include(
      """"compaction":{"attempts_without_lease":5,"lease_hold":"1h","lease_wait":"5m"}"""
    )
    // And no change of it is one that what was ingested cannot follow, either way: it says how a
    // compaction waits for the runs of a source, and nothing of what they write.
    breaking(version(profile = slower)) shouldBe empty
    breaking(version(), last = version(profile = slower)) shouldBe empty
  }

  test(
    "how long a claim of the LogStore may wait for its process changes the hash, and breaks nothing"
  ) {
    def logStore(section: String): String = ProfileText + s"logstore: $section\n"

    // The profiles of before the field, and one that says its default, keep their hash.
    version().text should not include "logstore"
    version(profile = logStore("{}")).hash shouldBe version().hash
    version(profile = logStore("{ claim_idle: 5m }")).hash shouldBe version().hash

    // Another value is another configuration, which a run records.
    val shorter = version(profile = logStore("{ claim_idle: 30s }"))
    shorter.hash should not be version().hash
    shorter.text should include(""""logstore":{"claim_idle":"30s"}""")
    // It says how the database bounds a claim, and nothing of what is written.
    breaking(shorter) shouldBe empty
    breaking(version(), last = shorter) shouldBe empty
  }

  test("the margin of the guard of a vacuum changes the hash, and breaks nothing") {
    def vacuum(section: String): String = ProfileText + s"vacuum: $section\n"

    // The profiles of before the field, and one that says its default, keep their hash.
    version().text should not include "vacuum"
    version(profile = vacuum("{}")).hash shouldBe version().hash
    version(profile = vacuum("{ guard_margin: 5m }")).hash shouldBe version().hash

    // Another value is another configuration, which a run records.
    val wider = version(profile = vacuum("{ guard_margin: 15m }"))
    wider.hash should not be version().hash
    wider.text should include(""""vacuum":{"guard_margin":"15m"}""")
    // It says what a vacuum takes the clocks to differ by, and nothing of what is written.
    breaking(wider) shouldBe empty
    breaking(version(), last = wider) shouldBe empty
  }

  test("from how many rows a batch of Silver stages them changes the hash, and breaks nothing") {
    def staging(fromRows: Long): String =
      ProfileText + s"silver: { staging: { from_rows: $fromRows } }\n"

    // The profiles of before the field, and one that says its default, keep their hash.
    version().text should not include "from_rows"
    version(profile = ProfileText + "silver: {}\n").hash shouldBe version().hash
    version(profile = ProfileText + "silver: { staging: {} }\n").hash shouldBe version().hash
    version(profile = staging(1000000L)).hash shouldBe version().hash

    // Another value is another configuration, which a run records: it did not run the same.
    Seq(0L, 5000L).foreach { rows =>
      version(profile = staging(rows)).hash should not be version().hash
      version(profile = staging(rows)).text should include(
        s""""silver":{"staging":{"from_rows":$rows}}"""
      )
    }
    // And no change of it is one that what was ingested cannot follow, either way: it says how a
    // batch keeps its rows while it writes them, and nothing of what the rows are.
    breaking(version(profile = staging(0L))) shouldBe empty
    breaking(version(), last = version(profile = staging(0L))) shouldBe empty
    breaking(
      version(profile = staging(5000L)),
      last = version(profile = staging(0L))
    ) shouldBe empty
  }

  test("a breaking change says its field and its two values, apart from what it would do") {
    val changes = ConfigVersion.breakingChanges(
      version().content,
      version(changed(SourceText, "column: updated_at", "column: modified_at"))
    )

    // What a batch that is not committed yet is refused with: it has ingested nothing that the
    // consequence could be of.
    changes.map(_.change) shouldBe
      Seq("load.watermark.column of the source was updated_at and is modified_at")
    changes.foreach(change => change.message shouldBe s"${change.change}: ${change.consequence}")
  }

  test("another key, another watermark column or another table is a breaking change") {
    breaking(
      version(changed(SourceText, "keys: [order_id]", "keys: [order_id, line]"))
    ) shouldBe Seq(
      """keys of the source was ["order_id"] and is ["order_id","line"]: the rows already in Silver were merged by the old key, and would not be found by the new one"""
    )
    breaking(
      version(changed(SourceText, "column: updated_at", "column: modified_at"))
    ) shouldBe Seq(
      "load.watermark.column of the source was updated_at and is modified_at: the watermark that is stored is a value of the old column"
    )
    breaking(
      version(changed(SourceText, "bronze/sales/orders", "bronze/sales/orders_v2"))
    ) shouldBe Seq(
      "targets.bronze.table of the source was bronze/sales/orders and is bronze/sales/orders_v2: the Bronze table is another, and the state of the source says what was written to the old one"
    )
    breaking(
      version(changed(SourceText, "silver/sales/orders", "silver/sales/orders_v2"))
    ) shouldBe Seq(
      "targets.silver.table of the source was silver/sales/orders and is silver/sales/orders_v2: the Silver table is another, and what was merged is in the old one"
    )
    breaking(
      version(changed(SourceText, "partition_by: [order_day]", "partition_by: [order_month]"))
    ) shouldBe Seq(
      """targets.silver.partition_by of the source was ["order_day"] and is ["order_month"]: a table is partitioned one way, and this one already is"""
    )
    breaking(
      version(profile = changed(ProfileText, "file:///data/lake", "file:///data/lake2"))
    ) shouldBe Seq(
      "lake.uri of the profile was file:///data/lake and is file:///data/lake2: every table of the source is in another place, and its state says what was written to the old one"
    )
  }

  private val Full = SourceText.replace(
    "  mode: incremental\n  watermark: { column: updated_at, lookback: 10m }\n",
    "  mode: full\n"
  )

  private val elsewhere = "the watermark that is stored is of what was read before, and going on " +
    "from it would skip rows of what is read now without a word"

  test("a source loaded by a watermark that reads another table or database is a breaking change") {
    breaking(
      version(changed(SourceText, "table: public.orders", "table: public.orders_v2"))
    ) shouldBe
      Seq(s"connector.table of the source was public.orders and is public.orders_v2: $elsewhere")
    breaking(
      version(changed(SourceText, "localhost:5432/sales", "localhost:5432/sales_replica"))
    ) shouldBe Seq(
      "connector.connection.url of the source was jdbc:postgresql://localhost:5432/sales and is " +
        s"jdbc:postgresql://localhost:5432/sales_replica: $elsewhere"
    )
    // Another host or another port is another database, as far as anybody can tell from here.
    breaking(
      version(changed(SourceText, "localhost:5432/sales", "db.internal:5432/sales"))
    ) should have size 1
    breaking(
      version(changed(SourceText, "localhost:5432/sales", "localhost:6432/sales"))
    ) should have size 1
    // Written another way, it is the same database: the port that is left out is 5432.
    breaking(version(changed(SourceText, "localhost:5432/sales", "localhost/sales"))) shouldBe empty

    val both = changed(
      changed(SourceText, "table: public.orders", "table: archive.orders"),
      "5432/sales",
      "5432/archive"
    )
    ConfigVersion.breakingChanges(version().content, version(both)).map(_.field) shouldBe
      Seq("connector.connection.url", "connector.table")
  }

  /** The changes that Bronze cannot follow, which a run into Bronze is refused for. */
  private def ofBronze(now: ConfigVersion, last: ConfigVersion = version()): Seq[String] =
    ConfigVersion.breakingChanges(last.content, now).filter(_.breaksBronze).map(_.message)

  test("a source loaded in full reads another table or another database as it likes") {
    val elsewhereInFull = changed(
      changed(Full, "table: public.orders", "table: public.orders_v2"),
      "5432/sales",
      "5432/archive"
    )

    // There is no watermark to go on from: a full load takes everything, whatever it is.
    breaking(version(elsewhereInFull), last = version(Full)) shouldBe empty
    // From a watermark to full loads, and from full loads to a watermark that starts anew:
    // nothing of Bronze is in the way. That the load is another is Silver's to refuse.
    ofBronze(version(elsewhereInFull)) shouldBe empty
    ofBronze(
      version(changed(SourceText, "table: public.orders", "table: public.orders_v2")),
      last = version(Full)
    ) shouldBe empty
    ConfigVersion
      .breakingChanges(version().content, version(elsewhereInFull))
      .map(change => change.field -> change.breaksSilver) shouldBe Seq("load.mode" -> true)
  }

  test("what the origin of a source is, is its connector's to say") {
    version().origin shouldBe
      Vector("source.connector.type", "source.connector.connection.url", "source.connector.table")
    // The origin is not content: it is in no hash.
    version().text should not include "origin"

    // A kind of connector that loads by a watermark names its own, and is held to it.
    final case class Feed(endpoint: String, token: SecretRef) extends ConnectorConfig {
      override def kind: String = "feed"
      override def canonical: Json = Json.obj(
        "endpoint" -> Json.fromString(endpoint),
        "token" -> Json.obj("secretRef" -> Json.fromString(token.toString))
      )
      override def origin: Seq[String] = Seq("endpoint")
    }
    def feed(endpoint: String, token: String): ConfigVersion = ConfigVersion.of(
      profile(ProfileText),
      source(SourceText).copy(connector = Feed(endpoint, SecretRef.Env(token)))
    )
    def fields(last: ConfigVersion, now: ConfigVersion): Seq[String] =
      ConfigVersion.breakingChanges(last.content, now).map(_.field)

    fields(feed("https://a.example/orders", "T1"), feed("https://b.example/orders", "T1")) shouldBe
      Seq("connector.endpoint")
    fields(
      feed("https://a.example/orders", "T1"),
      feed("https://a.example/orders", "T2")
    ) shouldBe empty
    // And another kind of connector altogether reads from somewhere else.
    fields(version(), feed("https://a.example/orders", "T1")) shouldBe Seq("connector.type")
  }

  test("a key is its columns, in whatever order a file lists them") {
    val two = changed(SourceText, "keys: [order_id]", "keys: [order_id, line]")
    val swapped = changed(SourceText, "keys: [order_id]", "keys: [line, order_id]")

    // Another order is another text, and so another hash: the content is what was written.
    version(swapped).hash should not be version(two).hash
    // It is the same key: what was merged by it is found by it.
    breaking(version(swapped), last = version(two)) shouldBe empty
    breaking(version(two), last = version(swapped)) shouldBe empty
    // A partitioning, though, is its columns in their order: that is how a table is laid out.
    val byDayThenShop =
      changed(SourceText, "partition_by: [order_day]", "partition_by: [order_day, shop]")
    val byShopThenDay =
      changed(SourceText, "partition_by: [order_day]", "partition_by: [shop, order_day]")
    breaking(version(byShopThenDay), last = version(byDayThenShop)).map(_.take(28)) shouldBe
      Seq("targets.silver.partition_by ")
  }

  test("every breaking change of a configuration is said, not the first alone") {
    val now = version(
      changed(
        changed(SourceText, "keys: [order_id]", "keys: [id]"),
        "column: updated_at",
        "column: modified_at"
      ),
      changed(ProfileText, "file:///data/lake", "file:///data/lake2")
    )

    ConfigVersion.breakingChanges(version().content, now).map(c => c.of -> c.field) shouldBe
      Seq("profile" -> "lake.uri", "source" -> "keys", "source" -> "load.watermark.column")
  }

  test("a breaking change says whether it is Bronze that cannot follow it") {
    val everything = changed(
      changed(
        changed(
          changed(
            changed(
              changed(SourceText, "keys: [order_id]", "keys: [id]"),
              "column: updated_at",
              "column: modified_at"
            ),
            "bronze/sales/orders",
            "bronze/sales/orders_v2"
          ),
          "silver/sales/orders",
          "silver/sales/orders_v2"
        ),
        "table: public.orders",
        "table: public.orders_v2"
      ),
      "localhost:5432/sales",
      "db.internal:5432/sales"
    )
    val now = version(everything, changed(ProfileText, "file:///data/lake", "file:///data/lake2"))

    val found = ConfigVersion.breakingChanges(version().content, now)

    // What was ingested: where it was read from and how far, and where it was written.
    found.filter(_.breaksBronze).map(_.field) shouldBe Seq(
      "lake.uri",
      "targets.bronze.table",
      "load.watermark.column",
      "connector.connection.url",
      "connector.table"
    )
    // What is made of Bronze afterwards.
    found.filterNot(_.breaksBronze).map(_.field) shouldBe Seq("targets.silver.table", "keys")
    // And what Silver cannot follow: what is made of Bronze, the table that its cursor is a
    // version of, and the column whose value is the order of a row (ADR-0028 §13).
    found.filter(_.breaksSilver).map(_.field) shouldBe Seq(
      "lake.uri",
      "targets.bronze.table",
      "targets.silver.table",
      "keys",
      "load.watermark.column"
    )

    // The partitioning of a Silver table that stays is Silver's as well.
    ConfigVersion
      .breakingChanges(
        version().content,
        version(changed(SourceText, "partition_by: [order_day]", "partition_by: [order_month]"))
      )
      .map(change => (change.field, change.breaksBronze, change.breaksSilver)) shouldBe
      Seq(("targets.silver.partition_by", false, true))

    // What a reset that keeps the watermark warns of (ADR-0021 §3).
    found.filter(_.movesBronze).map(_.field) shouldBe Seq("lake.uri", "targets.bronze.table")
    found.filter(_.ofWatermarkColumn).map(_.field) shouldBe Seq("load.watermark.column")
  }

  test("what a source stops doing, or starts doing, breaks nothing that was done") {
    val bronzeOnly = SourceText.replace(
      "  silver: { table: silver/sales/orders, partition_by: [order_day] }\n",
      ""
    )
    val full = Full

    // Silver given up, and taken up again later with another key: nothing merged is in the way.
    breaking(version(bronzeOnly.replace("keys: [order_id]", "keys: [id]"))) shouldBe empty
    breaking(
      version(changed(SourceText, "keys: [order_id]", "keys: [id]")),
      last = version(bronzeOnly)
    ) shouldBe empty
    // From a watermark to full loads and back: the watermark is another matter of the state,
    // and Bronze follows. Silver does not (ADR-0028 §13): it is said below.
    ofBronze(version(full)) shouldBe empty
    ofBronze(
      version(changed(SourceText, "column: updated_at", "column: modified_at")),
      last = version(full)
    ) shouldBe empty
  }

  // -------------------------------------------------------------------------------------------
  // What Silver cannot follow (ADR-0028 §13)
  // -------------------------------------------------------------------------------------------

  /** A source that is merged, with what it says of its columns and of its deletes. */
  private def merged(columns: String = "", more: String = ""): String =
    SourceText + more + (if (columns.isEmpty) "" else s"columns:\n$columns")

  private def ofSilver(now: ConfigVersion, last: ConfigVersion): Seq[String] = {
    val found = ConfigVersion.breakingChanges(last.content, now)
    // What is Silver's alone is nothing to Bronze.
    found.filter(_.breaksSilver).foreach(_.breaksBronze shouldBe false)
    found.filter(_.breaksSilver).map(_.message)
  }

  test(
    "whether a batch is a whole snapshot, and how deletes are found, are what Silver is made by"
  ) {
    ofSilver(version(Full), version()) shouldBe Seq(
      "load.mode of the source was incremental and is full: whether a batch is the whole of " +
        "its source says which rows Silver marks as deleted, and the rows already in it were " +
        "made the other way"
    )
    ofSilver(version(), version(Full)).map(_.takeWhile(_ != ':')) shouldBe
      Seq("load.mode of the source was full and is incremental")

    val marked = "how the rows that the source deleted are found says which rows Silver marks, " +
      "and the rows already in it were marked the other way, or not at all"
    val reconciled = merged(more = "deletes: { strategy: key_reconciliation }\n")
    val flagged = merged(more = "deletes: { strategy: deleted_flag, column: is_deleted }\n")
    val flaggedElsewhere = merged(more = "deletes: { strategy: deleted_flag, column: deleted }\n")
    // What one of the two says nothing of is a value too.
    ofSilver(version(reconciled), version()) shouldBe Seq(
      s"""deletes of the source was not said and is {"strategy":"key_reconciliation"}: $marked"""
    )
    ofSilver(version(), version(reconciled)) shouldBe Seq(
      s"""deletes of the source was {"strategy":"key_reconciliation"} and is not said: $marked"""
    )
    ofSilver(version(flagged), version(reconciled)) should have size 1
    ofSilver(version(flaggedElsewhere), version(flagged)) should have size 1
    ofSilver(version(flagged), version(flagged)) shouldBe empty
  }

  /**
   * A snapshot as the control plane gives it back, a jsonb: the keys of each object in an order
   * of its own, the shorter first, and a number written another way.
   */
  private def asStored(json: Json): Json =
    json.arrayOrObject(
      json.asNumber
        .flatMap(_.toBigDecimal)
        .fold(json)(number => Json.fromBigDecimal(number.setScale(number.scale + 1))),
      values => Json.fromValues(values.map(asStored)),
      fields =>
        Json.fromFields(fields.toList.sortBy { case (key, _) => (key.length, key) }.map {
          case (key, value) => key -> asStored(value)
        })
    )

  test("a snapshot is compared as JSON, whatever order its keys come back in and its numbers") {
    val marked = "how the rows that the source deleted are found says which rows Silver marks, " +
      "and the rows already in it were marked the other way, or not at all"
    val columns = "  email: { pii: email, silver: { mask: hmac } }\n" +
      "  day: { silver: { type: date, format: dd/MM/yyyy } }\n"
    val flagged = merged(columns, "deletes: { strategy: deleted_flag, column: deleted }\n")
    asStored(version(flagged).content).noSpaces should not be version(flagged).content.noSpaces
    Seq(version(), version(flagged)).foreach { now =>
      ConfigVersion.breakingChanges(asStored(now.content), now) shouldBe empty
    }

    // A value with a number in it is the same number however it is written. No field that is
    // compared has one yet.
    val withNumber = version(flagged).content.hcursor
      .downField("source")
      .downField("deletes")
      .withFocus(_.mapObject(_.add("since", Json.fromDoubleOrNull(1e-5))))
      .top
      .getOrElse(fail("a content with no source"))
    ConfigVersion.breakingChanges(
      asStored(withNumber),
      version(flagged).copy(content = withNumber)
    ) shouldBe empty

    // A change is said with the keys of each value in order, whatever order it has them in.
    ofSilver(version(flagged), version(merged(columns))) shouldBe Seq(
      """deletes of the source was not said and is """ +
        s"""{"column":"deleted","strategy":"deleted_flag"}: $marked"""
    )
    val stored = version(flagged).copy(content = asStored(version(flagged).content))
    val elsewhere = merged(columns, "deletes: { strategy: deleted_flag, column: removed }\n")
    ofSilver(version(elsewhere), stored) shouldBe Seq(
      """deletes of the source was {"column":"deleted","strategy":"deleted_flag"} and is """ +
        s"""{"column":"removed","strategy":"deleted_flag"}: $marked"""
    )
  }

  test("the mask, the type and the format of a column are what Silver is made by") {
    val plain = version(merged("  email: { pii: email }\n  amount: {}\n  day: {}\n"))
    def now(columns: String): ConfigVersion = version(merged(columns))

    ofSilver(now("  email: { pii: email, silver: { mask: hmac } }\n"), plain) shouldBe Seq(
      "columns.email.silver.mask of the source was not masked and is hmac: the values already " +
        "in Silver were written the other way"
    )
    ofSilver(plain, now("  email: { pii: email, silver: { mask: hmac } }\n")) shouldBe Seq(
      "columns.email.silver.mask of the source was hmac and is not masked: the values already " +
        "in Silver were written the other way"
    )
    ofSilver(
      now("  email: { silver: { mask: redact } }\n"),
      now("  email: { silver: { mask: hmac } }\n")
    ).map(_.take(56)) shouldBe Seq("columns.email.silver.mask of the source was hmac and is ")

    ofSilver(now("  amount: { silver: { type: \"decimal(12,2)\" } }\n"), plain) shouldBe Seq(
      "columns.amount.silver.type of the source was the type of Bronze and is decimal(12,2): " +
        "the values already in Silver have the other type"
    )
    ofSilver(
      now("  amount: { silver: { type: \"decimal(12,3)\" } }\n"),
      now("  amount: { silver: { type: \"decimal(12,2)\" } }\n")
    ) should have size 1
    // Written another way, it is the same type.
    ofSilver(
      now("  amount: { silver: { type: \"decimal( 12, 2 )\" } }\n"),
      now("  amount: { silver: { type: \"decimal(12,2)\" } }\n")
    ) shouldBe empty

    ofSilver(
      now("  day: { silver: { type: date, format: yyyy-MM-dd } }\n"),
      now("  day: { silver: { type: date, format: dd/MM/yyyy } }\n")
    ) shouldBe Seq(
      "columns.day.silver.format of the source was dd/MM/yyyy and is yyyy-MM-dd: the values " +
        "already in Silver were read by the other format, and those that it could not read " +
        "were set apart"
    )
    ofSilver(now("  day: { silver: { type: date, format: dd/MM/yyyy } }\n"), plain).map(
      _.takeWhile(_ != ':')
    ) shouldBe Seq(
      "columns.day.silver.type of the source was the type of Bronze and is date",
      "columns.day.silver.format of the source was not said and is dd/MM/yyyy"
    )

    // Every column, in the order of their names, each with what changed of it.
    ConfigVersion
      .breakingChanges(
        plain.content,
        now(
          "  email: { silver: { mask: hmac } }\n  amount: { silver: { type: long } }\n  day: { silver: { mask: redact } }\n"
        )
      )
      .map(_.field) shouldBe
      Seq("columns.amount.silver.type", "columns.day.silver.mask", "columns.email.silver.mask")
  }

  test("a source that says nothing of how long its quarantine keeps a record keeps its hash") {
    // ADR-0035: a week is what is written for a source that says nothing, and is not written.
    val unsaid = merged()
    val said = merged(more = "quarantine: { retention: 30d }\n")
    version(merged(more = "quarantine: { retention: 7d }\n")).hash shouldBe version(unsaid).hash
    version(said).hash should not be version(unsaid).hash
    version(said).content.noSpaces should include("\"quarantine\":{\"retention\":\"30d\"}")
    version(unsaid).content.noSpaces should not include "quarantine"
    // Read back, it is what it was; and it breaks nothing that was written: it is by what an
    // expiry of the quarantine goes, when one is asked for.
    val back = source(
      version(said).content.hcursor.downField("source").focus.map(_.noSpaces).getOrElse(fail())
    )
    back.quarantine shouldBe QuarantinePolicy(scala.concurrent.duration.Duration(30, "days"))
    breaking(version(said), version(unsaid)) shouldBe empty
    ofSilver(version(said), version(unsaid)) shouldBe empty
  }

  test("a source that says nothing of the statistics of a column keeps its hash") {
    // ADR-0035: `false` is what every column was, and is not written.
    val said = merged("  amount: { statistics: true }\n")
    val unsaid = merged("  amount: {}\n")
    version(merged("  amount: { statistics: false }\n")).hash shouldBe version(unsaid).hash
    version(said).hash should not be version(unsaid).hash
    version(said).content.noSpaces should include("\"amount\":{\"statistics\":true}")
    version(unsaid).content.noSpaces should not include "statistics"
    // Read back, it is the column that it was; and it breaks nothing that was written: a table
    // is told at its next write.
    val back = source(
      version(said).content.hcursor.downField("source").focus.map(_.noSpaces).getOrElse(fail())
    )
    back.columns("amount") shouldBe ColumnSpec(None, None, statistics = true)
    breaking(version(said), version(unsaid)) shouldBe empty
    ofSilver(version(said), version(unsaid)) shouldBe empty
  }

  test("what a source says of a column that is nothing to Silver changes as it likes") {
    val before = version(merged("  email: { pii: email, silver: { mask: hmac } }\n"))

    // What kind of personal data it is, and a column that is named and says nothing.
    ofSilver(
      version(
        merged("  email: { pii: contact, silver: { mask: hmac } }\n  phone: { pii: phone }\n")
      ),
      before
    ) shouldBe empty
    // A column is told from another case aside, here as in a table.
    ofSilver(version(merged("  Email: { pii: email, silver: { mask: hmac } }\n")), before) shouldBe
      empty
    ofSilver(version(merged("  Email: { pii: email }\n")), before).map(_.take(26)) shouldBe
      Seq("columns.Email.silver.mask ")
  }

  test("which columns Silver takes is what Silver is made by") {
    def taking(columns: String, named: String): ConfigVersion = version(
      changed(
        SourceText,
        "partition_by: [order_day] }",
        s"partition_by: [order_day], columns: $columns }"
      ) + s"columns:\n  order_day: {}\n$named"
    )
    val made =
      "Silver takes other columns, and the rows already in it were made with those of before"

    ofSilver(taking("declared", ""), taking("all", "")) shouldBe
      Seq(s"targets.silver.columns of the source was all and is declared: $made")
    ofSilver(taking("all", ""), taking("declared", "")) shouldBe
      Seq(s"targets.silver.columns of the source was declared and is all: $made")
    // Said or not, `all` is `all`.
    ofSilver(taking("all", ""), version(SourceText + "columns:\n  order_day: {}\n")) shouldBe empty

    // Where Silver takes the columns that are named, another column named is another table.
    ofSilver(taking("declared", "  Email: { pii: email }\n"), taking("declared", "")) shouldBe Seq(
      "columns of the source was [order_day] and is [email, order_day]: Silver takes the " +
        "columns that are named, and the rows already in it were made with those of before"
    )
    ofSilver(taking("declared", ""), taking("declared", "  email: {}\n")) should have size 1
    ofSilver(
      taking("declared", "  EMAIL: {}\n"),
      taking("declared", "  email: {}\n")
    ) shouldBe empty
    // Where it takes them all, a column that is named is one that it took already.
    ofSilver(taking("all", "  email: { pii: email }\n"), taking("all", "")) shouldBe empty
  }

  test("the lake, the Bronze table and the watermark column are of Bronze and of Silver") {
    val bronzeOnly = SourceText.replace(
      "  silver: { table: silver/sales/orders, partition_by: [order_day] }\n",
      ""
    )
    def both(
        source: String => String,
        profile: String = ProfileText
    ): Seq[(String, Boolean, Boolean)] =
      ConfigVersion
        .breakingChanges(version().content, version(source(SourceText), profile))
        .map(change => (change.field, change.breaksBronze, change.breaksSilver))
    def ofBronzeAlone(source: String => String, profile: String = ProfileText) =
      ConfigVersion
        .breakingChanges(version(bronzeOnly).content, version(source(bronzeOnly), profile))
        .map(change => (change.field, change.breaksBronze, change.breaksSilver))

    val moved: String => String = changed(_, "bronze/sales/orders", "bronze/sales/orders_v2")
    val byAnother: String => String = changed(_, "column: updated_at", "column: modified_at")
    val elsewhere = changed(ProfileText, "file:///data/lake", "file:///data/lake2")

    // The cursor of Silver is a version of the Bronze table, and the value of the watermark
    // column is the order of a row.
    both(moved) shouldBe Seq(("targets.bronze.table", true, true))
    both(byAnother) shouldBe Seq(("load.watermark.column", true, true))
    both(identity, elsewhere) shouldBe Seq(("lake.uri", true, true))
    // A source that is not merged has nothing in Silver to break.
    ofBronzeAlone(moved) shouldBe Seq(("targets.bronze.table", true, false))
    ofBronzeAlone(byAnother) shouldBe Seq(("load.watermark.column", true, false))
    ofBronzeAlone(identity, elsewhere) shouldBe Seq(("lake.uri", true, false))
    // Where the rows come from is Bronze's: Silver reads Bronze, wherever Bronze reads.
    both(changed(_, "table: public.orders", "table: public.orders_v2")) shouldBe
      Seq(("connector.table", true, false))
  }

  test("the name that a rename gives the watermark column in Bronze is what Silver is made by") {
    def renamed(renames: String): String = merged(more = s"schema: { renames: { $renames } }\n")
    val order = "the watermark column is under another name in Bronze, and its value is the " +
      "order of a row in Silver: the rows that Bronze has under the other have nothing under " +
      "this one, and would be taken for older than every row that Silver has"

    ofSilver(version(renamed("updated_at: modified")), version()) shouldBe Seq(
      s"schema.renames.updated_at of the source was not renamed and is modified: $order"
    )
    ofSilver(version(), version(renamed("updated_at: modified"))) shouldBe Seq(
      s"schema.renames.updated_at of the source was modified and is not renamed: $order"
    )
    ofSilver(
      version(renamed("updated_at: changed")),
      version(renamed("updated_at: modified"))
    ) shouldBe
      Seq(s"schema.renames.updated_at of the source was modified and is changed: $order")
    // By the rename that takes the column, its old name in another case among them, and by no
    // other: what counts is the name that it has in Bronze.
    ofSilver(version(renamed("Updated_At: modified")), version()) should have size 1
    ofSilver(
      version(renamed("UPDATED_AT: modified")),
      version(renamed("updated_at: modified"))
    ) shouldBe empty
    ofSilver(version(renamed("amount: total")), version()) shouldBe empty
    // Bronze follows it: the watermark is a value that the source has under the column named.
    ConfigVersion
      .breakingChanges(version().content, version(renamed("updated_at: modified")))
      .map(change => (change.field, change.breaksBronze, change.breaksSilver)) shouldBe
      Seq(("schema.renames.updated_at", false, true))
    // Another watermark column is one change, of both, whatever its rename.
    ConfigVersion
      .breakingChanges(
        version().content,
        version(changed(renamed("updated_at: modified"), "column: updated_at", "column: changed"))
      )
      .map(_.field) shouldBe Seq("load.watermark.column")
  }

  test("a source that is not merged, or was not, has nothing in Silver to break") {
    val bronzeOnly = SourceText.replace(
      "  silver: { table: silver/sales/orders, partition_by: [order_day] }\n",
      ""
    )
    val bronzeInFull = Full.replace(
      "  silver: { table: silver/sales/orders, partition_by: [order_day] }\n",
      ""
    )
    // No Silver before and none now: the mode of the load is Bronze's to follow, and it does.
    ConfigVersion.breakingChanges(version(bronzeOnly).content, version(bronzeInFull)) shouldBe empty
    // Silver taken up now: there is nothing in it that another configuration made.
    ConfigVersion.breakingChanges(
      version(bronzeOnly).content,
      version(
        Full + "deletes: { strategy: deleted_flag, column: gone }\ncolumns:\n  email: { silver: { mask: hmac } }\n"
      )
    ) shouldBe empty
  }

  test("a snapshot that an older application wrote is compared by what it has") {
    val older = Json.obj(
      "schema_version" -> Json.fromInt(0),
      "source" -> Json.obj(
        "id" -> Json.fromString("sales.orders"),
        "keys" -> Json.arr(Json.fromString("order_id")),
        "targets" -> Json.obj(
          "bronze" -> Json.obj("table" -> Json.fromString("bronze/sales/orders_old"))
        ),
        "a_field_of_then" -> Json.fromString("whatever")
      )
    )

    ConfigVersion.breakingChanges(older, version()).map(_.field) shouldBe Seq(
      "targets.bronze.table"
    )
    ConfigVersion.breakingChanges(Json.obj(), version()) shouldBe empty
  }
}
