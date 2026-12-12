package lakehouse.ingestion.it.demo

import java.util.SplittableRandom

import scala.concurrent.duration._
import scala.util.hashing.MurmurHash3

/**
 * Which processes of the demo whole are killed with -9, and how long after each was started
 * (discovery §17, P11.9 e): of the seed alone, so that the same seed kills the same processes as
 * long after their start, and a demo that found something wrong after a process was killed can
 * be run again with the same kills.
 *
 * A process is known to the plan by which it is (`KillPlan.Process`): its role, the round of its
 * role, its step in that round, and its try, since one that is killed is started again at once,
 * as a scheduler retries a job that died, and that is its next try. Whether it is killed, and
 * when, is of the seed and of which it is alone: not of what any other process did, of when, or
 * of the order in which the plan is asked.
 *
 * What a process was doing when it was killed is of the speed of the machine, and the report of
 * the demo says it (`DemoReport`): the same seed kills the same process as long after it was
 * started, and where in the engine that falls is the machine's. Killing a process at a point of
 * the engine that a test chooses is what `KilledRunSpec`, `KilledSilverRunSpec` and
 * `KilledCompactionSpec` do.
 *
 * @param seed of the plan: that of the deliveries of the demo
 * @param oneIn of how many processes of a role one is killed, on average
 * @param from the soonest after its start that a process is killed, in whole seconds
 * @param to the latest
 */
final case class KillPlan(seed: Long, oneIn: Int, from: FiniteDuration, to: FiniteDuration) {
  require(oneIn >= 1, s"one in $oneIn")
  require(from >= Duration.Zero && from <= to, s"from $from to $to")

  /** How long after it was started a process is killed; none, for one that is not. */
  def after(process: KillPlan.Process): Option[FiniteDuration] = {
    // Of a text that says which process it is, and of nothing of how Scala hashes a case class.
    val which = s"${process.role}/${process.round}/${process.step}/${process.attempt}"
    val random = new SplittableRandom(seed * KillPlan.Spread + MurmurHash3.stringHash(which))
    Option.when(random.nextInt(oneIn) == 0) {
      from + random.nextInt((to - from).toSeconds.toInt + 1).seconds
    }
  }
}

object KillPlan {

  /**
   * A process of the demo, as the plan knows it.
   *
   * @param role its role, as the plan names it (`roleOf`), and not as the journal of the demo
   *   does, with the ids of its sources, which are new in each demo
   * @param round the round of its role, from 1
   * @param step its step in the round, from 1
   * @param attempt its try of the step, from 1: the one after a try that was killed
   */
  final case class Process(role: String, round: Int, step: Int, attempt: Int) {
    override def toString: String = s"$role, round $round, step $step, try $attempt"
  }

  /** The roles of the demo, as the plan names them: each source by its format, the compactor. */
  def roleOf(format: String): String = s"the source of $format"
  val Compactor = "the compactor"

  /** Spreads the seeds of two plans apart, before what each process adds to it. */
  private val Spread = 0x9e3779b97f4a7c15L
}
