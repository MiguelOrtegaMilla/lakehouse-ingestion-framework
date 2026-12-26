import sbt._
import sbt.Keys._

/**
 * Enforces the module dependency rules of ADR-0012 on the *resolved* classpath.
 *
 * The build graph already stops `core` from declaring Spark. What it does not stop is a library
 * added to `core` that pulls Spark, Hadoop or a JDBC driver in transitively: the import would
 * then compile. This check inspects every module on the compile classpath, `provided` included,
 * and fails the build on a forbidden one.
 */
object ModuleBoundaries {

  val checkBoundaries =
    taskKey[Unit]("Fails if the resolved compile classpath breaks the ADR-0012 module rules")

  /** Forbids every module of `organization` whose name starts with `namePrefix`. */
  final case class Forbidden(organization: String, namePrefix: String = "") {
    def matches(m: ModuleID): Boolean =
      m.organization == organization && m.name.startsWith(namePrefix)

    override def toString: String = s"$organization:${namePrefix}*"
  }

  /** The modules of Scala itself, which must all have the version of the build's Scala. */
  private val ScalaModules = Set("scala-library", "scala-reflect", "scala-compiler")

  /** The forbidden groups the rules of ADR-0012 are written in. */
  object Forbid {
    val spark: Forbidden = Forbidden("org.apache.spark")
    val deltaSpark: Forbidden = Forbidden("io.delta", "delta-spark")
    val anyDelta: Forbidden = Forbidden("io.delta")
    val hadoop: Forbidden = Forbidden("org.apache.hadoop")
    // Delta's Unity Catalog client libraries, which `delta-storage` depends on (ADR-0016).
    val unityCatalog: Forbidden = Forbidden("io.unitycatalog")
    // Every log4j module, the API included: a library logs through slf4j-api and leaves the
    // logging backend to the application that runs it.
    val log4j: Forbidden = Forbidden("org.apache.logging.log4j")
    // What applies migrations. It runs as the role that owns the schemas, which nothing that
    // ingests ever is (ADR-0013 §3): it is the command line's, and no library's.
    val flyway: Forbidden = Forbidden("org.flywaydb")
    val jdbc: Seq[Forbidden] = Seq(Forbidden("org.postgresql"), Forbidden("com.zaxxer"), flyway)
    // The JSON parser behind circe-parser. The versions that limit the depth of what they read
    // are built with a Scala newer than the build's (Dependencies.circeCore).
    val jawn: Forbidden = Forbidden("org.typelevel", "jawn-")
  }

  /**
   * @param forbidden external modules that must not appear on the compile classpath
   * @param allowProjectDependencies false for a module that must stay extractable as a library
   */
  def rules(
      forbidden: Seq[Forbidden],
      allowProjectDependencies: Boolean = true
  ): Seq[Setting[_]] = Seq(
    checkBoundaries := {
      val log = streams.value.log
      val id = thisProject.value.id
      val external = (Compile / dependencyClasspath).value.flatMap(_.get(moduleID.key))

      val forbiddenModules = for {
        m <- external
        rule <- forbidden.find(_.matches(m))
      } yield s"$m (rule $rule)"

      val forbiddenProjects =
        if (allowProjectDependencies) Nil
        else
          thisProject.value.dependencies.map(d => s"project dependency on '${d.project.project}'")

      // The Scala library that the code is compiled against and that the tests run on is the
      // build's, which is Spark's (ADR-0014). A dependency built with a newer Scala asks for a
      // newer library, and sbt would give it one (Dependencies.scalaAlignment).
      val scala = scalaVersion.value
      val resolved =
        (Compile / externalDependencyClasspath).value ++ (Test / externalDependencyClasspath).value
      val otherScala = resolved
        .flatMap(_.get(moduleID.key))
        .filter(m => m.organization == "org.scala-lang" && ScalaModules(m.name))
        .filter(_.revision != scala)
        .map(m => s"${m.organization}:${m.name}:${m.revision} (the build's Scala is $scala)")
        .distinct

      // snappy-java is the one library that the build raises above the version that Spark and
      // Hadoop bring (Dependencies.snappyRaised): no classpath has the one that they ask for.
      val snappy = Dependencies.Versions.snappy
      val otherSnappy = resolved
        .flatMap(_.get(moduleID.key))
        .filter(m => m.organization == "org.xerial.snappy" && m.name == "snappy-java")
        .filter(_.revision != snappy)
        .map(m => s"${m.organization}:${m.name}:${m.revision} (the build raises it to $snappy)")
        .distinct

      val violations = forbiddenModules ++ forbiddenProjects ++ otherScala ++ otherSnappy
      if (violations.nonEmpty)
        sys.error(
          violations.mkString(s"[$id] violates ADR-0012 module boundaries:\n  - ", "\n  - ", "")
        )
      log.info(s"[$id] module boundaries OK (${external.size} external modules checked)")
    }
  )
}
