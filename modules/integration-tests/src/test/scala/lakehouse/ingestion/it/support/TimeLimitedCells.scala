package lakehouse.ingestion.it.support

import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{Await, Promise, TimeoutException}
import scala.util.{Failure, Success, Try}

import org.scalatest.OutcomeOf.outcomeOf
import org.scalatest.{Outcome, TestSuite, TestSuiteMixin}

/**
 * Each test of a matrix, a cell, has a time to end, on a thread of its own. One that does not,
 * as one whose commit Delta tries again and again at a version that is taken, fails with its
 * name and where it was, and the matrix goes on, instead of the job hanging until its own limit.
 *
 * Not `TimeLimitedTests`: it interrupts the thread of the test and then waits for the test to
 * return, which a loop that does not heed an interrupt never does. Here the thread of the cell
 * is interrupted, its jobs of Spark are stopped, and it is left as it is: nothing in it can be
 * made to end, and its source is its own, which no other cell touches.
 */
trait TimeLimitedCells extends TestSuiteMixin {
  this: TestSuite with LocalSparkSuite =>

  /**
   * How long a cell may take: some twenty times what one takes, the first of the suite included,
   * which warms Spark up.
   */
  protected def cellTimeLimit: FiniteDuration

  abstract override def withFixture(test: NoArgTest): Outcome = {
    val ended = Promise[Outcome]()
    val cell = new Thread(() => ended.complete(Try(super.withFixture(test))): Unit)
    cell.setName(s"cell: ${test.name}")
    cell.setDaemon(true)
    cell.start()
    Try(Await.result(ended.future, cellTimeLimit)) match {
      case Success(outcome) => outcome
      case Failure(_: TimeoutException) =>
        // Where it was: what it was doing at that moment, by the frames at the top, and in
        // which step of the run and of the cell, by the frames of this application.
        val frames = cell.getStackTrace.toSeq
        val where = (frames.take(3) ++ Seq("...") ++
          frames
            .drop(3)
            .filter(frame =>
              frame.getClassName.startsWith(TimeLimitedCells.Application) &&
                !frame.getClassName.contains("$$Lambda")
            )
            .take(20))
          .mkString("\n    at ")
        cell.interrupt()
        spark.sparkContext.cancelAllJobs()
        outcomeOf(
          fail(
            s"the cell \"${test.name}\" did not end in $cellTimeLimit: it hung, and was left " +
              s"as it was. It was at\n    at $where"
          )
        )
      case Failure(other) => throw other
    }
  }
}

object TimeLimitedCells {

  /** The package whose frames say in which step a cell that hung was. */
  private val Application = "lakehouse.ingestion."
}
