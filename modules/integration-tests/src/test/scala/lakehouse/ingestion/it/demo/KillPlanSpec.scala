package lakehouse.ingestion.it.demo

import scala.concurrent.duration._

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** The plan of the processes that the demo whole kills: of the seed alone (P11.9 e). */
final class KillPlanSpec extends AnyFunSuite with Matchers {

  private def plan(seed: Long) = KillPlan(seed, oneIn = 5, from = 3.seconds, to = 60.seconds)

  private val processes = for {
    role <- Seq(KillPlan.roleOf("csv"), KillPlan.roleOf("json"), KillPlan.Compactor)
    round <- 1 to 40
    step <- 1 to 6
    attempt <- 1 to 2
  } yield KillPlan.Process(role, round, step, attempt)

  private def killed(of: KillPlan): Seq[(KillPlan.Process, FiniteDuration)] =
    processes.flatMap(process => of.after(process).map(process -> _))

  test("the same seed kills the same processes as long after their start, asked in any order") {
    val one = killed(plan(7))
    one should not be empty
    killed(plan(7)) shouldBe one
    // Asked from the last to the first, by another plan of the same seed.
    val again = plan(7)
    processes.reverse
      .flatMap(process => again.after(process).map(process -> _))
      .reverse shouldBe one
    killed(plan(8)) should not be one
    // The try that comes after a killed one is a process of its own, with a fate of its own.
    val firsts = processes.filter(_.attempt == 1)
    firsts.map(again.after) should not be firsts.map(first => again.after(first.copy(attempt = 2)))
  }

  test("about one process in so many is killed, in whole seconds from the soonest to the latest") {
    val all = (1L to 5L).flatMap(seed => killed(plan(seed)))
    val share = all.size.toDouble / (processes.size * 5)
    share should (be > 0.15 and be < 0.25)
    all.map(_._2) should contain only ((3 to 60).map(_.seconds): _*)
    all.map(_._2).distinct.size should be > 40
    // One in one kills each, and no span is a delay that is always the same.
    val each = KillPlan(1L, oneIn = 1, from = 9.seconds, to = 9.seconds)
    processes.flatMap(each.after) shouldBe Seq.fill(processes.size)(9.seconds)
    an[IllegalArgumentException] should be thrownBy KillPlan(1L, 0, 1.second, 2.seconds)
    an[IllegalArgumentException] should be thrownBy KillPlan(1L, 5, 3.seconds, 2.seconds)
  }
}
