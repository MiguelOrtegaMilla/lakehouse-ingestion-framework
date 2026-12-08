package lakehouse.ingestion.it.silver

import scala.util.Using

import lakehouse.ingestion.it.ingestion.FaultMatrixSpec
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The kinds of a matrix of faults are all in its list, whichever of them a JVM makes first. A
 * matrix registers a test for each kind of its list (`Kind.All`) as it is built, and the suites of
 * a part of CI, or of the stress runs, are built in one JVM, one after another: a suite built
 * before it may name one of its kinds before anything reads the list, as the matrix of a run that
 * stages its rows does. A kind made of a member of the object that lists it has that object made
 * while it is being made itself, and is in the list as null for as long as the JVM lives: the
 * matrix of Silver was aborted so as it was built in the stress runs, where every suite is built
 * in one JVM, and never in a part of CI, which has the two matrices apart (P10.12).
 *
 * A JVM makes a class once, so each kind is made first in a loader of its own, which loads the
 * classes of its matrix again, and the list is read there after it.
 */
final class FaultMatrixKindsSpec extends AnyFunSuite with Matchers {

  import FaultMatrixKindsSpec._

  private val matrices: Seq[(String, AnyRef, Seq[AnyRef])] = Seq(
    ("of Silver", SilverFaultMatrixSpec.Kind, SilverFaultMatrixSpec.Kind.All),
    ("of Bronze", FaultMatrixSpec.Kind, FaultMatrixSpec.Kind.All)
  )

  for ((matrix, list, kinds) <- matrices; kind <- kinds) {
    test(s"the matrix $matrix lists every kind when the one made first is $kind") {
      // The classes of the companion of the matrix, its kinds and their list among them.
      val companion = list.getClass.getName.takeWhile(_ != '$') + "$"
      val loader = new Apart(companion, getClass.getClassLoader)
      Class.forName(kind.getClass.getName, true, loader)

      val listed = Class.forName(list.getClass.getName, true, loader)
      val all = listed.getMethod("All").invoke(listed.getField("MODULE$").get(null))
      all.asInstanceOf[Seq[AnyRef]].map(Option(_).map(_.getClass.getName)) shouldBe
        kinds.map(each => Some(each.getClass.getName))
    }
  }
}

object FaultMatrixKindsSpec {

  /**
   * A loader that loads itself the classes whose names begin with `prefix`, from where `parent`
   * has them, and leaves every other class to `parent`: those classes are made again in it.
   */
  final private class Apart(prefix: String, parent: ClassLoader) extends ClassLoader(parent) {

    override protected def loadClass(name: String, resolve: Boolean): Class[_] =
      if (!name.startsWith(prefix)) super.loadClass(name, resolve)
      else
        getClassLoadingLock(name).synchronized {
          Option(findLoadedClass(name)).getOrElse {
            val file = name.replace('.', '/') + ".class"
            val bytes = Using.resource(parent.getResourceAsStream(file))(_.readAllBytes())
            defineClass(name, bytes, 0, bytes.length)
          }
        }
  }
}
