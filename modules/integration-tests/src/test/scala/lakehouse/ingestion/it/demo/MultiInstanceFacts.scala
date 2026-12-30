package lakehouse.ingestion.it.demo

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, ResultSet}
import java.time.OffsetDateTime

import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

import lakehouse.ingestion.core.config.{RootUri, Source, SourceId}
import lakehouse.ingestion.core.control.{
  FailureClass,
  Layer,
  Quarantine,
  RunId,
  RunKind,
  RunStatus,
  SourceLayer,
  Staging
}
import lakehouse.ingestion.engine.control.StoredJson
import lakehouse.ingestion.it.demo.MultiInstanceVerifier._
import lakehouse.ingestion.it.stress.RegistryReader
import lakehouse.ingestion.logstore.TableIdentity
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog

/**
 * Reads what `MultiInstanceVerifier` is given, from a deployment whose processes have all ended:
 * the lake, the registry of the LogStore and the control plane, each read apart, so that none of
 * them is taken at the word of another.
 *
 *  - '''The log of each table''' is read as files, line by line, with nothing of Delta's replay:
 *    what a commit says of its run is the field `run_id` of its `userMetadata`, read here, and
 *    not by what the engine reads a commit with (`CommitMetadata`). Each table is read through
 *    Delta first, on the LogStore of the deployment, so that a commit that a writer took and
 *    did not publish is published, as the next reader of a deployment would; a table that Delta
 *    cannot read is read as files all the same, and why Delta could not is kept.
 *  - '''The registry''' is read with plain SQL (`RegistryReader`), as the stress runs read it.
 *  - '''The runs''' are read of `control.ingestion_run`, with what the next compaction of a table
 *    found of one that did not say its commit (`control.compaction_found`), and what the view of
 *    the compactions says of each (`observability.compactions`).
 *  - '''The rows on each side of the commit of a compaction''' are read through Delta, at the
 *    version before it and at its own, each row as JSON with every column. A version that Delta
 *    cannot read leaves the commit with no rows compared, which the verifier names, with why.
 *
 * Who writes each table is what the configuration of the sources says: the table of a source in
 * each layer, its quarantine and its staging.
 */
object MultiInstanceFacts {

  /**
   * @param session a session on the LogStore of the deployment, coordinated
   * @param sources the sources of the demo: the runs read are theirs, and so are the tables,
   *   unless `whole`
   * @param control a connection to the database of the control plane and of the registry, as a
   *   role that reads both
   * @param invocations the processes of the demo, as its launcher wrote them down
   * @param whole whether every table of the lake is read, those that no source names among them:
   *   for a lake that is the demo's alone
   */
  def read(
      session: SparkSession,
      lake: RootUri,
      sources: Seq[Source],
      control: Connection,
      invocations: Seq[Invocation],
      whole: Boolean
  ): Facts = {
    val runs = runsOf(control, sources.map(_.id))
    val compactions = runs.filter(_.kind == RunKind.Compact).map(_.id).toSet
    val writing = writersOf(sources)
    // The tables that a source names for its rows: the others are quarantines and stagings.
    val ofRows =
      sources.flatMap(source => Layer.All.flatMap(SourceLayer.table(source, _))).map(_.value).toSet
    val read = directoriesOf(lake)
      .filter { case (name, _) => whole || writing.contains(name) }
      .map { case (name, directory) =>
        val uri = s"${lake.value}/$name"
        tableOf(
          session,
          control,
          name,
          uri,
          directory,
          writing.getOrElse(name, Set.empty),
          ofRows(name)
        ) -> uri
      }
    val kept = for {
      (table, uri) <- read
      commit <- table.commits.sortBy(_.version)
      if commit.run.exists(compactions) && commit.version > 0
    } yield keptAt(session, table.name, uri, commit.version)
    Facts(read.map(_._1), runs, kept, invocations, controlPlaneOf(control))
  }

  /** The identity of the control plane, as its schema has it. */
  private def controlPlaneOf(control: Connection): String =
    Using.resource(control.prepareStatement("SELECT id::text FROM control.control_plane")) {
      statement =>
        Using.resource(statement.executeQuery()) { rows =>
          if (rows.next()) rows.getString(1)
          else throw new IllegalStateException("the control plane has no identity")
        }
    }

  /** Why something could not be read: what was thrown, and each cause of it. */
  def why(failure: Throwable): String =
    Iterator
      .iterate(failure)(_.getCause)
      .takeWhile(_ != null)
      .take(5)
      .map(thrown => s"${thrown.getClass.getName}: ${thrown.getMessage}")
      .mkString("; caused by ")

  /** The sequences that write each table, by its name: as the configuration of each source says. */
  def writersOf(sources: Seq[Source]): Map[String, Set[Writer]] =
    sources
      .flatMap { source =>
        Layer.All.flatMap { layer =>
          val names = SourceLayer.table(source, layer).toSeq ++
            Seq(Quarantine.table(source.id, layer), Staging.table(source.id, layer))
          names.map(_.value -> Writer(source.id, layer))
        }
      }
      .groupMap(_._1)(_._2)
      .view
      .mapValues(_.toSet)
      .toMap

  /** Every table under the root of the lake, by its name, and its directory. */
  private def directoriesOf(lake: RootUri): Seq[(String, Path)] = {
    val root = Paths.get(URI.create(lake.value))
    Using.resource(Files.walk(root)) { paths =>
      paths.iterator.asScala
        .filter(path => path.getFileName.toString == "_delta_log" && Files.isDirectory(path))
        .map(_.getParent)
        .map(directory => root.relativize(directory).iterator.asScala.mkString("/") -> directory)
        .toList
        .sortBy(_._1)
    }
  }

  private val CommitFile = """(\d{20})\.json""".r

  private def tableOf(
      session: SparkSession,
      control: Connection,
      name: String,
      uri: String,
      directory: Path,
      writers: Set[Writer],
      ofRows: Boolean
  ): Table = {
    // A commit that a writer took and did not publish is published by the next reader.
    val notPublished = Try(DeltaLog.forTable(session, uri).update()).failed.toOption.map(why)
    val files = Using
      .resource(Files.list(directory.resolve("_delta_log")))(_.iterator.asScala.toList)
      .flatMap { file =>
        file.getFileName.toString match {
          case CommitFile(version) => Some(version.toLong -> file)
          case _ => None
        }
      }
      .sortBy(_._1)
    val path = new HadoopPath(uri)
    val key = TableIdentity.of(path, path.getFileSystem(session.sparkContext.hadoopConfiguration))
    val registry = RegistryReader.view(control, key.value)
    val commits = files.map { case (version, file) =>
      version -> Try(Files.readAllLines(file, UTF_8).asScala.toSeq).toEither.left
        .map(failure => s"its file could not be read: ${why(failure)}")
        .flatMap(commitOf(version, _))
    }
    Table(
      name,
      files.map(_._1),
      commits.collect { case (_, Right(commit)) => commit },
      registry.registeredVersion,
      registry.entries.map { entry =>
        Entry(entry.version, entry.complete, entry.runId.flatMap(RunId.parse(_).toOption))
      },
      writers,
      registry.taint,
      commits.collect { case (version, Left(why)) => version -> why }.toMap,
      notPublished,
      ofRows
    )
  }

  /** A commit, of the lines of its file; or why the file is no commit. */
  private def commitOf(version: Long, lines: Seq[String]): Either[String, Commit] = {
    val actions = lines.zipWithIndex.filter(_._1.trim.nonEmpty).map { case (line, at) =>
      StoredJson.parse(line).left.map(reason => s"its line ${at + 1} is no JSON: $reason")
    }
    actions.collectFirst { case Left(reason) => reason } match {
      case Some(reason) => Left(reason)
      case None if actions.isEmpty => Left("it has no action")
      case None =>
        val all = actions.collect { case Right(action) => action }
        val info = all.flatMap(_.hcursor.downField("commitInfo").focus).headOption
        def said(field: String): Option[String] =
          info.flatMap(_.hcursor.get[String](field).toOption)
        val itself = said("userMetadata").flatMap(StoredJson.parse(_).toOption)
        val run = itself
          .flatMap(_.hcursor.get[String]("run_id").toOption)
          .flatMap(RunId.parse(_).toOption)
        // Read from the file, and not as the engine reads it: what the commit says in its text.
        val controlPlane =
          itself.flatMap(_.hcursor.downField("state").get[String]("control_plane").toOption)
        val batches =
          all.flatMap(_.hcursor.downField("txn").get[String]("appId").toOption)
        val changesData = all.exists { action =>
          Seq("add", "remove").exists { kind =>
            action.hcursor.downField(kind).get[Boolean]("dataChange").contains(true)
          }
        }
        Right(Commit(version, run, said("operation"), changesData, batches, controlPlane))
    }
  }

  /** The rows of a table on each side of a commit; or why Delta could not read a side. */
  private def keptAt(session: SparkSession, name: String, uri: String, version: Long): Kept = {
    def rowsAt(at: Long): Either[String, Map[String, Long]] =
      Try(
        session.read
          .format("delta")
          .option("versionAsOf", at)
          .load(uri)
          .toJSON
          .collect()
          .toSeq
          .groupMapReduce(identity)(_ => 1L)(_ + _)
      ).toEither.left.map(failure => s"Delta could not read version $at: ${why(failure)}")
    Kept(
      name,
      version,
      for (before <- rowsAt(version - 1); after <- rowsAt(version)) yield Rows(before, after)
    )
  }

  private val Runs =
    """SELECT r.run_id::text, r.source_id, r.layer, r.run_kind, r.status, r.error_class,
      |       r.instance_id, r.started_at, r.finished_at, r.compaction_table,
      |       coalesce(r.compacted #>> '{commit,version}', f.compacted #>> '{commit,version}'),
      |       CASE WHEN r.compacted -> 'commit' IS NOT NULL THEN r.compacted ->> 'under_leases'
      |            ELSE coalesce(f.compacted ->> 'under_leases', r.compacted ->> 'under_leases')
      |       END,
      |       v.committed, v.version, r.skipped_for_run::text, coalesce(r.write_conflicts, 0),
      |       r.batch_seq
      |  FROM control.ingestion_run r
      |  LEFT JOIN control.compaction_found f ON f.run_id = r.run_id
      |  LEFT JOIN observability.compactions v ON v.run_id = r.run_id
      | WHERE r.source_id = ANY (?)
      | ORDER BY r.started_at, r.run_id""".stripMargin

  private def known[T](what: String, parsed: Either[String, T]): T =
    parsed.fold(reason => throw new IllegalStateException(s"$what $reason"), identity)

  /**
   * The runs of the sources, as the control plane has them, by when each started: what a demo
   * that is still running has shown so far is read of them (`MultiInstanceVerifier.shownSoFar`).
   */
  def runsOf(control: Connection, sources: Seq[SourceId]): Seq[Run] =
    Using.resource(control.prepareStatement(Runs)) { statement =>
      statement.setArray(1, control.createArrayOf("text", sources.map(_.value).toArray[AnyRef]))
      Using.resource(statement.executeQuery()) { rows =>
        Iterator.continually(rows).takeWhile(_.next()).map(runOf).toList
      }
    }

  private def runOf(row: ResultSet): Run = {
    def text(column: Int): Option[String] = Option(row.getString(column))
    def instant(column: Int) =
      Option(row.getObject(column, classOf[OffsetDateTime])).map(_.toInstant)
    val id = known("the run_id of a run", RunId.parse(row.getString(1)))
    val viewed = text(13) match {
      case Some("yes") => Viewed.Yes(row.getLong(14))
      case Some("no") => Viewed.No
      case _ => Viewed.Unknown
    }
    Run(
      id,
      known(s"the source of $id", SourceId.parse(row.getString(2))),
      known(s"the layer of $id", Layer.parse(row.getString(3))),
      known(s"the kind of $id", RunKind.parse(row.getString(4))),
      known(s"the status of $id", RunStatus.parse(row.getString(5))),
      row.getString(7),
      instant(8).getOrElse(throw new IllegalStateException(s"$id has no start")),
      instant(9),
      text(6).map(failure => known(s"the failure of $id", FailureClass.parse(failure))),
      text(10).map { table =>
        Compaction(table, text(11).map(_.toLong), text(12).map(_.toBoolean), viewed)
      },
      text(15).map(run => known(s"the run that $id was skipped for", RunId.parse(run))),
      row.getInt(16),
      text(17).map(_.toLong)
    )
  }
}
