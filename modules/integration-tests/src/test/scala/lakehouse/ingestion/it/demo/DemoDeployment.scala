package lakehouse.ingestion.it.demo

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path, StandardCopyOption}
import java.time.Instant

import lakehouse.ingestion.core.config.{Loaded, Source, SourceId}
import lakehouse.ingestion.core.control.Layer
import lakehouse.ingestion.it.support.DeploymentFiles
import lakehouse.ingestion.it.support.FileGenerator.{Delivery, Format}

/**
 * What the demo of several processes runs on (discovery §17, P11.9): two sources of files, one
 * of CSV and one of JSON, that write one table of Bronze and one of Silver between them, in a
 * deployment as `run` and `compact` are started with, its profile and its sources in files.
 *
 * The table of Silver is the hard case that a deployment may have: it is partitioned by a column
 * of the key of each source, `region`, and not by the source, as the configuration lets a table
 * of several sources be (`Configuration.fanIn`; ADR-0010). The `MERGE`s of the two sources may
 * meet in a partition, and a compaction of the table is of the table whole, under the leases of
 * both once it has lost its attempts without them (ADR-0031 §1, ADR-0033 §1). Silver types the
 * amount and the moment of an order, as `GeneratedSilverFilesSpec` does; nothing in a file is
 * of a type that Silver refuses, so the quarantine of Silver stays empty, and what a source sets
 * apart is in its quarantine of Bronze.
 *
 * @param files the deployment, whose lake and landing zone the demo is alone in
 * @param ids the ids of the two sources: the one of CSV, then the one of JSON
 * @param tables what the names of the two tables end with, apart from those of any other demo
 *   of the same lake
 * @param compaction what the profile says of a compaction, as its section is written; the
 *   defaults, unless it is given
 */
final class DemoDeployment(
    files: DeploymentFiles,
    ids: (SourceId, SourceId),
    tables: String,
    compaction: Option[String] = None
) {

  /** The regions of the records of both sources: the partitions of the table of Silver. */
  val Regions: Seq[String] = Seq("north", "south", "east", "west")

  val bronzeTable = s"bronze/demo/orders_$tables"
  val silverTable = s"silver/demo/orders_$tables"

  /**
   * The profile of every process of the demo: a run tries a conflict again for a minute, far
   * longer than two writers of one table meet for.
   */
  lazy val profile: Path =
    files.profileFile(retries = Some("1m"), compaction = compaction)

  private def source(id: SourceId, format: Format): Source = {
    Files.createDirectories(files.directoryOf(id))
    val text =
      s"""id: $id
         |connector: { type: file, path: ${files
          .directoryOf(id)
          .getFileName}, format: ${format.name} }
         |load: { mode: new_files }
         |keys: [id, region]
         |columns:
         |  amount: { silver: { type: "decimal(6,2)" } }
         |  placed_at: { silver: { type: timestamp } }
         |quality: { max_rejected_ratio: 0.5 }
         |targets:
         |  bronze: { table: $bronzeTable }
         |  silver: { table: $silverTable, partition_by: [region] }
         |""".stripMargin
    Files.write(files.sources.resolve(s"$id.yaml"), text.getBytes(UTF_8))
    Source.load(s"$id.yaml", text) match {
      case Right(Loaded(loaded, _)) => loaded
      case Left(errors) =>
        throw new IllegalStateException(errors.toChain.toList.map(_.message).mkString("; "))
    }
  }

  /** The source of CSV, and the source of JSON. */
  val shop: Source = source(ids._1, Format.Csv)
  val web: Source = source(ids._2, Format.Json)
  val sources: Seq[Source] = Seq(shop, web)

  def formatOf(of: Source): Format = if (of.id == shop.id) Format.Csv else Format.Json

  /** Where a file is written before it is moved into the directory of its source, whole. */
  private lazy val incoming: Path =
    Files.createDirectories(files.landing.getParent.resolve("incoming"))

  /**
   * Leaves the files of a delivery for a source, as a producer that writes each file apart and
   * moves it in once it is whole: a run that lists the directory meanwhile sees a file whole or
   * not at all. Each was last changed an hour ago, so it is complete for any run.
   */
  def leave(of: Source, delivery: Delivery): Unit =
    delivery.files.foreach { file =>
      val written = incoming.resolve(file.name)
      Files.write(written, delivery.bytesOf(file))
      Files.setLastModifiedTime(written, FileTime.from(Instant.now().minusSeconds(3600)))
      Files.move(
        written,
        files.directoryOf(of.id).resolve(file.name),
        StandardCopyOption.ATOMIC_MOVE
      ): Unit
    }

  private def command(name: String, of: Source, more: String*): Seq[String] =
    Seq(name, "--profile", profile.toString, "--sources", files.sources.toString) ++
      Seq("--source", of.id.value) ++ more

  /** The command line of the runs of a source into a layer, as many as it has to make. */
  def run(of: Source, layer: Layer): Seq[String] =
    if (layer == Layer.Bronze) command("run", of) else command("run", of, "--layer", layer.name)

  /**
   * The command line of a compaction of the table of a source in a layer, or of its quarantine
   * there.
   */
  def compact(of: Source, layer: Layer, quarantine: Boolean = false): Seq[String] =
    command("compact", of, "--layer", layer.name) ++ Option.when(quarantine)("--quarantine")
}
