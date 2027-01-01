package lakehouse.ingestion.it.vacuum

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.it.control.ReadsTheViews
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the view of saved states says of a sequence (discovery §13.5; ADR-0037 §2; observability
 * V9), on real runs, read by the role that reads the views and nothing else: where its state
 * is, and what is to be done before it is nowhere but in the control plane.
 *
 * The view is read from the control plane alone, as `save-state --due` reads what is due. A
 * sequence is made due by the time of its last batch, written back as the superuser: no test
 * waits half the time that a table keeps its log for.
 */
final class SavedStatesViewSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with VacuumSuite
    with ReadsTheViews {

  /**
   * What the view says of a sequence: its state, the batch that it is under, for how many days
   * its table was last found to keep its log, if a run has looked at it, the command that
   * saves it, the batch that the last look found, what the state was taken from, and whether
   * the look said it to the table.
   */
  private def said(of: Source, layer: Layer = Layer.Bronze): Seq[String] = read(
    "SELECT state, batch_seq::text, " +
      "coalesce((extract(epoch FROM keeps_log) / 86400)::int::text, '-'), " +
      "coalesce(to_save, '-'), coalesce(looked_at_batch::text, '-'), " +
      "coalesce(taken_from, '-'), (said_at_version IS NOT NULL)::text " +
      "FROM observability.saved_states WHERE sequence = ?",
    sequence(of, layer).value
  ).loneElement

  private def committed(of: Source, ago: String): Unit = lastBatchCommitted(sequence(of), ago)

  private def twoBatches(): Source = {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    orders
  }

  test(
    "the view says of a sequence that its state is in its commit, then due, then past its " +
      "log, each with what is to be done, and saved once a run saved it"
  ) {
    val orders = twoBatches()
    val save = "save-state --due"

    // No run has looked at its table: for how long it keeps its log is not known, and the
    // state is due at once, as `save-state --due` has it.
    said(orders) shouldBe Seq("due", "2", "-", save, "-", "-", "false")
    read(
      "SELECT table_path, (due_at = committed_at)::text, coalesce(leaves_log_at::text, '-') " +
        "FROM observability.saved_states WHERE sequence = ?",
      sequence(orders).value
    ).loneElement shouldBe Seq(orders.targets.bronze.table.value, "true", "-")

    val did = vacuumed(vacuum(orders, Layer.Bronze))

    // Thirty days is what Delta keeps a log for, and what the look found of this table.
    said(orders) shouldBe Seq("saved", "2", "30", "-", "2", "commit", "true")
    read(
      "SELECT looked_by_run::text, table_path, said_at_version::text, " +
        "(due_at < leaves_log_at)::text FROM observability.saved_states WHERE sequence = ?",
      sequence(orders).value
    ).loneElement shouldBe Seq(
      did.run.uuid.toString,
      orders.targets.bronze.table.value,
      statesSaidIn(bronze(orders)).loneElement.toString,
      "true"
    )

    // A batch more, and the state of the sequence is in the commit of that one, by its age.
    toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    said(orders) shouldBe Seq("in its commit", "3", "30", "-", "-", "-", "false")
    committed(orders, "14 days")
    said(orders) shouldBe Seq("in its commit", "3", "30", "-", "-", "-", "false")
    committed(orders, "16 days")
    said(orders) shouldBe Seq("due", "3", "30", save, "-", "-", "false")
    committed(orders, "31 days")
    said(orders) shouldBe Seq("past its log", "3", "30", save, "-", "-", "false")
  }

  test("the view has one row for each sequence of a source, and goes by what a look found") {
    val ours = twoFilesInSilver()
    // The table of Silver keeps its log for a time that is not that of Delta, and a look at it
    // writes that down: the view, which opens no table, goes by it from then on.
    keeps(silver(ours))
    spark.sql(
      s"ALTER TABLE delta.`${silver(ours).uri}` SET TBLPROPERTIES " +
        "('delta.logRetentionDuration' = 'interval 10 days')"
    ): Unit

    read(
      "SELECT layer, coalesce(backfill_id, '-'), state FROM observability.saved_states " +
        "WHERE source_id = ? ORDER BY layer",
      ours.id.value
    ) shouldBe Seq(Seq("bronze", "-", "due"), Seq("silver", "-", "due"))
    said(ours, Layer.Silver)(2) shouldBe "-"

    vacuumed(vacuum(ours, Layer.Silver))

    said(ours, Layer.Silver).take(3) shouldBe Seq("saved", "2", "10")
    // The table of Bronze is another, which no run has looked at.
    said(ours).take(3) shouldBe Seq("due", "2", "-")
  }

  test(
    "the view says of a state whose commit is out of the log that it is only in the control " +
      "plane, until the next batch of its sequence, or that it is lost"
  ) {
    val orders = twoBatches()
    keeps(bronze(orders))
    logCleanedUp(orders)
    vacuumed(vacuum(orders, Layer.Bronze))

    said(orders).take(5) shouldBe Seq("control plane only", "2", "30", "-", "2")

    // The next batch says its state in its commit.
    toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    said(orders).take(5) shouldBe Seq("in its commit", "3", "30", "-", "-")

    // And one that neither its commit nor the control plane says: the control plane does not
    // have the batch that the table has as the last of the sequence.
    val lost = twoBatches()
    keeps(bronze(lost))
    logCleanedUp(lost)
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_state SET last_committed_batch_seq = 1 " +
          "WHERE source_id = ? AND layer = 'bronze'",
        lost.id.value
      ) shouldBe 1: Unit
    }
    vacuumed(vacuum(lost, Layer.Bronze))

    said(lost).take(5) shouldBe Seq("lost", "1", "30", "-", "2")
  }
}
