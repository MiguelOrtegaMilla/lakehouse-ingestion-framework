package lakehouse.ingestion.it.logstore

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.Try

/**
 * A write held at its commit while another commits under it, in one JVM, with Delta's store for
 * `file://` under both (`RecordingLogStore`).
 *
 * The write is held at the write of the file of its commit, on the thread that makes it, after
 * it has read the table and written its rows: what it meets when it is let go is Delta's own
 * check of a commit against the ones that won, as a run meets it. Delta takes a lock of its own
 * around a commit in one JVM where a store says that a partial write may be seen, and the other
 * writer would wait for the held one: the store says otherwise while a write is held.
 *
 * The switches of `RecordingLogStore` are of the whole JVM: one write is held at a time, and the
 * store is as it was made when this returns.
 */
object HeldCommit {

  /**
   * Runs `ours` on a thread of its own, holds its commit of a version at the write of its file
   * while `theirs` runs on the thread of the caller, and then lets it go on.
   *
   * @param version the version that `ours` commits first, by what it read of its table
   * @return what came of `ours`
   */
  def under(version: Long)(ours: => Unit)(theirs: => Unit): Try[Unit] =
    heard(version)(ours)(theirs)._1

  /**
   * As `under`, with what the store was asked meanwhile, which it forgets once the write is let
   * go: each commit that the two wrote, and each that failed.
   */
  def heard(version: Long)(ours: => Unit)(
      theirs: => Unit
  ): (Try[Unit], Seq[RecordingLogStore.Event]) = {
    val writer = new AtomicReference[Thread]
    val reached = new CountDownLatch(1)
    val released = new CountDownLatch(1)
    RecordingLogStore.answerPartialWriteVisible(false)
    RecordingLogStore.onCommitWrite { committed =>
      if ((Thread.currentThread() eq writer.get) && committed == version) {
        reached.countDown()
        if (!released.await(2, TimeUnit.MINUTES))
          throw new IllegalStateException("the held commit was never let go")
      }
      RecordingLogStore.Delegate
    }
    try {
      val outcome = Future {
        writer.set(Thread.currentThread())
        ours
      }(ExecutionContext.global)
      if (!reached.await(2, TimeUnit.MINUTES))
        throw new IllegalStateException(Try(Await.result(outcome, 1.second)).toString)
      try theirs
      finally released.countDown()
      (Try(Await.result(outcome, 2.minutes)), RecordingLogStore.events)
    } finally RecordingLogStore.reset()
  }
}
