package lakehouse.ingestion.it.support

import org.scalatest.Tag

/**
 * Marks the demo of several processes of the engine, whole (P11.9): up to half an hour, four JVMs
 * at one time, its report written to `target/demo`. Neither `sbt test` nor `sbt stress` runs it;
 * `sbt demoEngine` runs it alone (see `build.sbt`, configuration `Demo`), and so does
 * `scripts/demo-engine.sh`.
 */
object DemoTest extends Tag("lakehouse.ingestion.it.Demo")
