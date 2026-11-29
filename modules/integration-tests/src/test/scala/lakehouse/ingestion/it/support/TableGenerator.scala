package lakehouse.ingestion.it.support

import java.sql.{Connection, SQLException, Types}
import java.time.temporal.ChronoUnit
import java.time.{Instant, OffsetDateTime, ZoneOffset}

import scala.collection.immutable.SortedMap
import scala.concurrent.duration._
import scala.util.Using

/**
 * A table of a database as its own applications change it, made from a seed: the same seed
 * gives the same changes, to the microsecond, on any machine (`java.util.Random` is specified
 * to).
 *
 * The table has the columns of the orders of the demo source (`conf/sources/sales.orders.yaml`):
 * a key, an email that may be null, an amount, a status, and `updated_at`, the moment of the
 * last change of the row, which a load by a watermark goes by.
 *
 * A '''round''' is the changes that the applications make while a batch is to come, all
 * stamped inside one window of time `(lower, upper]`, as ADR-0020 has a window; the one batch
 * that reads that window is run after them. The time of a round is the generator's, and not a
 * clock's: a row says the moment it was given, whatever the time is when it is written. What a
 * round has is said by a `Mix`, in numbers; the seed decides the rest. Besides rows that are
 * inserted, updated and deleted, a round has one kind of row for each thing that a load by a
 * watermark is to get right, or is known to get wrong:
 *
 *  - '''Ties.''' Rows that share one moment, in three groups: one a microsecond after the lower
 *    bound, one at the upper bound itself, and one inside the window.
 *  - '''Replaced.''' A row inserted and updated again before its window is read: the first of
 *    its images is never there to be read.
 *  - '''Moved.''' A row inserted in the window and updated again with a moment of the next one:
 *    its first image has left the window before the window is read.
 *  - '''Lost.''' A row inserted in a transaction that is still open when its window is read, and
 *    committed after: it comes into view behind the watermark, and no window holds it again.
 *  - '''Early.''' A row inserted with a moment of the next window, in a transaction that commits
 *    before that window is read.
 *
 * The rows of the last two are written in one transaction that a test commits when it says
 * (`Held`). The rows of the last three are never changed again by a later round, so that what
 * a test says of them stays true.
 *
 * With the changes comes what the table is (`Table`): what a reader sees when a batch is read,
 * and so what each batch is to have. A test compares Bronze with that, and not with what it
 * reads back from the source.
 *
 * Between two rounds, the owner of the table may alter it (`Alteration`), as an application that
 * changes what it keeps does: a column added, one dropped, a type widened, or one changed to a
 * type that is no widening (ADR-0025 §3). The rounds after it make their rows for the table as
 * it is then (`Shape`).
 */
object TableGenerator {

  /** The table, made by its owner, as the applications of the source have it. */
  def create(c: Connection, table: String): Unit =
    Using.resource(c.createStatement()) { statement =>
      statement.execute(
        s"""CREATE TABLE $table (
           |  order_id bigint PRIMARY KEY,
           |  customer_email text,
           |  amount numeric(12,2) NOT NULL,
           |  status text NOT NULL,
           |  updated_at timestamptz NOT NULL
           |)""".stripMargin
      ): Unit
    }

  /**
   * A row of the table, with every value as the database keeps it. A column that the table does
   * not have has nothing in it: `channel` until it is added, and `customerEmail` once it is
   * dropped. The amount is a decimal whatever its type is, and as text it is its digits.
   */
  final case class Row(
      orderId: Long,
      customerEmail: Option[String],
      amount: BigDecimal,
      status: String,
      updatedAt: Instant,
      channel: Option[String] = None
  ) {

    /**
     * What a seed means is said by the rows of its rounds (`Round.describe`). A row with no
     * channel is said as rows were before a table could have one, so that a seed of a table that
     * is never altered means what it meant.
     */
    override def toString: String = {
      val values = Seq[String](
        orderId.toString,
        customerEmail.toString,
        amount.toString,
        status,
        updatedAt.toString
      ) ++ channel.map(Some(_).toString)
      values.mkString("Row(", ",", ")")
    }
  }

  /**
   * The columns of the table, in their order, each with its type as PostgreSQL names it
   * (`format_type`).
   */
  final case class Shape(columns: Vector[(String, String)]) {
    def has(column: String): Boolean = columns.exists(_._1 == column)
    def typeOf(column: String): Option[String] = columns.collectFirst { case (`column`, t) => t }

    private[TableGenerator] def retyped(column: String, to: String): Shape =
      Shape(columns.map { case (name, kind) => name -> (if (name == column) to else kind) })
  }

  object Shape {

    /** The table as `create` makes it. */
    val Created: Shape = Shape(
      Vector(
        "order_id" -> "bigint",
        "customer_email" -> "text",
        "amount" -> "numeric(12,2)",
        "status" -> "text",
        "updated_at" -> "timestamp with time zone"
      )
    )
  }

  /** A change that the owner of the table makes to it, between two rounds. */
  sealed abstract class Alteration(val sql: String) {

    /** The table after it; one that cannot take it is refused. */
    def of(shape: Shape): Shape
  }

  object Alteration {

    /** The channel of an order, at the end of the table: the rows there have nothing in it. */
    case object AddChannel extends Alteration("ADD COLUMN channel text") {
      def of(shape: Shape): Shape = {
        require(!shape.has("channel"), "the table has a channel already")
        Shape(shape.columns :+ ("channel" -> "text"))
      }
    }

    /** The email of a customer is no longer kept. */
    case object DropEmail extends Alteration("DROP COLUMN customer_email") {
      def of(shape: Shape): Shape = {
        require(shape.has("customer_email"), "the table has no email")
        Shape(shape.columns.filterNot(_._1 == "customer_email"))
      }
    }

    /**
     * The amount to `numeric(16,2)`: a widening, with every value kept. Half the amounts after
     * it, by the seed, are of more digits than `numeric(12,2)` holds.
     */
    case object WidenAmount extends Alteration("ALTER COLUMN amount TYPE numeric(16,2)") {
      def of(shape: Shape): Shape = {
        require(shape.typeOf("amount").contains("numeric(12,2)"), "the amount is not numeric(12,2)")
        shape.retyped("amount", "numeric(16,2)")
      }
    }

    /** The amount to text, which is no widening: each value is its digits, as numeric has them. */
    case object AmountAsText
        extends Alteration("ALTER COLUMN amount TYPE text USING amount::text") {
      def of(shape: Shape): Shape = {
        require(shape.typeOf("amount").exists(_.startsWith("numeric")), "the amount is no number")
        shape.retyped("amount", "text")
      }
    }
  }

  sealed trait Change { def orderId: Long }
  object Change {
    final case class Insert(row: Row) extends Change { def orderId: Long = row.orderId }

    /** Another image of a row that is there: every value but the key may change. */
    final case class Update(row: Row) extends Change { def orderId: Long = row.orderId }
    final case class Delete(orderId: Long) extends Change
  }

  /** A stretch of time that a batch reads: after `lower`, up to `upper` and with it. */
  final case class Window(lower: Instant, upper: Instant) {
    require(lower.isBefore(upper), "a window ends after it starts")
    def holds(moment: Instant): Boolean = moment.isAfter(lower) && !moment.isAfter(upper)
  }

  /**
   * What a round has. Every number is of rows; `ties` is of each of its three groups.
   *
   * @param updates rows that are there, given another image
   * @param deletes rows that are there, deleted
   */
  final case class Mix(
      inserts: Int = 0,
      updates: Int = 0,
      deletes: Int = 0,
      ties: Int = 0,
      replaced: Int = 0,
      moved: Int = 0,
      lost: Int = 0,
      early: Int = 0
  ) {
    require(
      Seq(inserts, updates, deletes, ties, replaced, moved, lost, early).forall(_ >= 0),
      "no negative"
    )
  }

  /**
   * The table as a reader sees it: the rows that are committed, and its columns. The rows of the
   * kinds that are never changed again are `spared`, and a round chooses the rows that it
   * updates or deletes among the others.
   */
  final case class Table(
      rows: SortedMap[Long, Row],
      lastKey: Long,
      spared: Set[Long],
      shape: Shape = Shape.Created
  ) {

    /** The table once it is altered: a column that it drops has nothing in its rows from then. */
    def altered(by: Alteration): Table = {
      val after = by.of(shape)
      copy(
        rows =
          if (after.has("customer_email")) rows
          else
            rows.map { case (key, row) =>
              key -> row.copy(customerEmail = None)
            },
        shape = after
      )
    }

    def after(changes: Seq[Change]): Table =
      changes.foldLeft(this) {
        case (table, Change.Insert(row)) =>
          require(!table.rows.contains(row.orderId), s"${row.orderId} is there already")
          table.copy(
            rows = table.rows.updated(row.orderId, row),
            lastKey = table.lastKey max row.orderId
          )
        case (table, Change.Update(row)) =>
          require(table.rows.contains(row.orderId), s"${row.orderId} is not there")
          table.copy(rows = table.rows.updated(row.orderId, row))
        case (table, Change.Delete(key)) =>
          require(table.rows.contains(key), s"$key is not there")
          table.copy(rows = table.rows.removed(key))
      }

    /** The rows that a batch of `window` reads, by their key. */
    def visibleIn(window: Window): Vector[Row] =
      rows.valuesIterator.filter(row => window.holds(row.updatedAt)).toVector
  }

  object Table {
    val Empty: Table = Table(SortedMap.empty, 0L, Set.empty)
  }

  /**
   * The changes of a round, in the order they are written, and what each of its kinds is.
   *
   * @param committed the changes that are committed before the batch of the window is read
   * @param held the changes of a transaction that is open while it is read: the rows `lost`
   *   and `early`
   * @param ties each moment that rows share, with the keys of the rows that the round gave it
   * @param replaced the two images of each row that was replaced
   * @param moved the two images of each row that was moved
   * @param deleted the last image of each row that was deleted
   */
  final case class Round(
      number: Int,
      window: Window,
      shape: Shape,
      committed: Vector[Change],
      held: Vector[Change],
      ties: Vector[(Instant, Vector[Long])],
      replaced: Vector[(Row, Row)],
      moved: Vector[(Row, Row)],
      lost: Vector[Row],
      early: Vector[Row],
      deleted: Vector[Row]
  ) {

    /** The table when the batch of the window reads it: what was committed, and not what is held. */
    def whenRead(before: Table): Table =
      before
        .after(committed)
        .copy(spared = before.spared ++ (moved.map(_._1) ++ lost ++ early).map(_.orderId))

    /** The table once the held transaction is committed as well. */
    def afterwards(before: Table): Table = whenRead(before).after(held)

    /** Every change of the round, the held ones last, one to a line: what a seed means. */
    def describe: String =
      (committed.map("committed " + _) ++ held.map("held " + _)).mkString("\n")
  }

  /**
   * The round of a seed.
   *
   * @param number which round it is, from 1: two rounds of one seed are apart
   * @param window the window whose batch is read after it; its length is a whole number of
   *   seconds, and the next window is as long and starts where it ends
   * @param before the table before the round, as the rounds before it left it
   */
  def round(seed: Long, number: Int, window: Window, before: Table, mix: Mix): Round = {
    require(number >= 1, "a round from 1")
    val seconds = ChronoUnit.SECONDS.between(window.lower, window.upper)
    require(
      window.lower.plusSeconds(seconds) == window.upper && seconds <= Int.MaxValue,
      "a window of whole seconds"
    )
    // The number is spread over every bit of the seed, as FileGenerator does with a delivery.
    val random = new java.util.Random(seed ^ (number * 0x9e3779b97f4a7c15L))
    val next = Window(window.upper, window.upper.plusSeconds(seconds))
    val keys = Iterator.from(1).map(before.lastKey + _)

    /** A moment of a window, after its lower bound and up to its upper bound, to the microsecond. */
    def momentIn(of: Window): Instant =
      of.lower.plus(
        1L + random.nextInt(seconds.toInt) * 1000000L + random.nextInt(1000000),
        ChronoUnit.MICROS
      )
    // A value for each column of the table as it is, in the order of the columns of a row: a
    // table that was never altered takes from the seed what it always took.
    val shape = before.shape
    def row(key: Long, at: Instant): Row = {
      val emailOf = if (shape.has("customer_email")) email(random) else None
      val amountOf = amount(random, shape)
      val statusOf = status(random)
      val channelOf = if (shape.has("channel")) channel(random) else None
      Row(key, emailOf, amountOf, statusOf, at, channelOf)
    }
    def inserted(at: => Instant): Row = row(keys.next(), at)

    // The rows that are there and may be changed, in an order that the seed decides.
    val there = shuffled(random, before.rows.keys.filterNot(before.spared).toVector)
    require(
      there.size >= mix.updates + mix.deletes,
      s"${there.size} rows to change, and the mix has ${mix.updates + mix.deletes}"
    )
    val deleted = there.take(mix.deletes).map(before.rows)
    val updated =
      there.slice(mix.deletes, mix.deletes + mix.updates).map(key => row(key, momentIn(window)))

    val inserts = Vector.fill(mix.inserts)(inserted(momentIn(window)))
    val middle = Iterator
      .continually(momentIn(window))
      .find(at => at != window.lower.plus(1, ChronoUnit.MICROS) && at != window.upper)
      .get
    val tieMoments = Vector(window.lower.plus(1, ChronoUnit.MICROS), middle, window.upper)
    val tied = tieMoments.map(at => at -> Vector.fill(mix.ties)(inserted(at)))
    val replaced = Vector.fill(mix.replaced) {
      val first = inserted(momentIn(window))
      first -> row(first.orderId, momentIn(window))
    }
    val moved = Vector.fill(mix.moved) {
      val first = inserted(momentIn(window))
      first -> row(first.orderId, momentIn(next))
    }
    val lost = Vector.fill(mix.lost)(inserted(momentIn(window)))
    val early = Vector.fill(mix.early)(inserted(momentIn(next)))

    Round(
      number,
      window,
      shape,
      committed = deleted.map(r => Change.Delete(r.orderId)) ++
        updated.map(Change.Update) ++
        (inserts ++ tied.flatMap(_._2) ++ replaced.map(_._1) ++ moved.map(_._1))
          .map(Change.Insert) ++
        (replaced.map(_._2) ++ moved.map(_._2)).map(Change.Update),
      held = (lost ++ early).map(Change.Insert),
      ties = tied.map { case (at, rows) => at -> rows.map(_.orderId) },
      replaced = replaced,
      moved = moved,
      lost = lost,
      early = early,
      deleted = deleted
    )
  }

  /** A round that deletes every row of the table, in one transaction. */
  def emptying(number: Int, window: Window, before: Table): Round =
    Round(
      number,
      window,
      before.shape,
      committed = before.rows.keys.toVector.map(Change.Delete),
      held = Vector.empty,
      ties = Vector.empty,
      replaced = Vector.empty,
      moved = Vector.empty,
      lost = Vector.empty,
      early = Vector.empty,
      deleted = before.rows.values.toVector
    )

  // -----------------------------------------------------------------------------------------------
  // The changes, written
  // -----------------------------------------------------------------------------------------------

  /** A transaction left open, with the changes that it holds; it is committed once, or never. */
  final class Held private[TableGenerator] (connection: Connection) extends AutoCloseable {
    def commit(): Unit = connection.commit()

    /** Ends the transaction with nothing committed, if it was not; and the connection. */
    def close(): Unit = connection.close()
  }

  /**
   * Writes a round to `table`: its committed changes in one transaction, and its held ones in
   * another, left open on a connection of its own.
   *
   * @param connect a connection of the owner of the table, each time it is called
   */
  def write(round: Round, table: String, connect: () => Connection): Held = {
    Using.resource(connect())(c => inOneTransaction(c, table, round)(round.committed)(_.commit()))
    val held = connect()
    try {
      inOneTransaction(held, table, round)(round.held)(_ => ())
      new Held(held)
    } catch {
      case failure: Throwable =>
        held.close()
        throw failure
    }
  }

  /**
   * Alters `table`, in a transaction of its own. An `ALTER TABLE` waits for every transaction
   * that touched the table to end, so it waits for its lock no longer than `lockTimeout`: one
   * that a test left held fails it, and does not hang the test.
   *
   * @param connect a connection of the owner of the table
   */
  def alter(
      alteration: Alteration,
      table: String,
      connect: () => Connection,
      lockTimeout: FiniteDuration = 5.seconds
  ): Unit =
    Using.resource(connect()) { c =>
      c.setAutoCommit(false)
      Using.resource(c.createStatement()) { statement =>
        statement.execute(s"SET LOCAL lock_timeout = '${lockTimeout.toMillis}ms'")
        try statement.execute(s"ALTER TABLE $table ${alteration.sql}"): Unit
        catch {
          case held: SQLException if held.getSQLState == "55P03" =>
            throw new IllegalStateException(
              s"$table is held by a transaction that is open: commit or close it before an " +
                "alteration",
              held
            )
        }
      }
      c.commit()
    }

  /** The rows of `table`, as a reader sees them, by their key, by the columns that it has. */
  def readBack(c: Connection, table: String): Vector[Row] =
    Using.resource(c.createStatement()) { statement =>
      val rows = statement.executeQuery(s"SELECT * FROM $table ORDER BY order_id")
      val meta = rows.getMetaData
      val columns = (1 to meta.getColumnCount).map(meta.getColumnName).toSet
      def optional(column: String): Option[String] =
        if (columns(column)) Option(rows.getString(column)) else None
      Iterator
        .continually(rows.next())
        .takeWhile(identity)
        .map { _ =>
          Row(
            rows.getLong("order_id"),
            optional("customer_email"),
            // Its digits, whether it is a number or a text.
            BigDecimal(rows.getString("amount")),
            rows.getString("status"),
            rows.getObject("updated_at", classOf[OffsetDateTime]).toInstant,
            optional("channel")
          )
        }
        .toVector
    }

  private def inOneTransaction(c: Connection, table: String, round: Round)(
      changes: Seq[Change]
  )(end: Connection => Unit): Unit = {
    c.setAutoCommit(false)
    // The key last, after the other columns of the table as the round has it.
    val columns = round.shape.columns.filterNot(_._1 == "order_id")
    val names = columns.map(_._1)
    changes.foreach {
      case Change.Insert(row) =>
        statement(
          c,
          s"INSERT INTO $table (${(names :+ "order_id").mkString(", ")}) " +
            s"VALUES (${Vector.fill(names.size + 1)("?").mkString(", ")})",
          columns,
          row
        )
      case Change.Update(row) =>
        statement(
          c,
          s"UPDATE $table SET ${names.map(_ + " = ?").mkString(", ")} WHERE order_id = ?",
          columns,
          row
        )
      case Change.Delete(key) =>
        Using.resource(c.prepareStatement(s"DELETE FROM $table WHERE order_id = ?")) { delete =>
          delete.setLong(1, key)
          require(delete.executeUpdate() == 1, s"$key was not there to delete")
        }
    }
    end(c)
  }

  /** A statement whose parameters are the values of a row for `columns`, its key last. */
  private def statement(
      c: Connection,
      sql: String,
      columns: Vector[(String, String)],
      row: Row
  ): Unit =
    Using.resource(c.prepareStatement(sql)) { statement =>
      def text(at: Int, value: Option[String]): Unit = value match {
        case Some(value) => statement.setString(at, value)
        case None => statement.setNull(at, Types.VARCHAR)
      }
      columns.zipWithIndex.foreach { case ((column, kind), i) =>
        val at = i + 1
        column match {
          case "customer_email" => text(at, row.customerEmail)
          case "amount" if kind == "text" =>
            statement.setString(at, row.amount.bigDecimal.toPlainString)
          case "amount" => statement.setBigDecimal(at, row.amount.bigDecimal)
          case "status" => statement.setString(at, row.status)
          case "updated_at" =>
            statement.setObject(at, OffsetDateTime.ofInstant(row.updatedAt, ZoneOffset.UTC))
          case "channel" => text(at, row.channel)
          case other => throw new IllegalArgumentException(s"no column $other")
        }
      }
      statement.setLong(columns.size + 1, row.orderId)
      require(statement.executeUpdate() == 1, s"${row.orderId} was not written")
    }

  // -----------------------------------------------------------------------------------------------
  // Values, as a source has them
  // -----------------------------------------------------------------------------------------------

  private val Emails = Vector(
    Some("ana.ruiz@example.com"),
    Some("o'brien@example.com"),
    Some("núñez.maría@example.es"),
    Some("\"quoted\"@example.com"),
    Some("李雷@example.cn"),
    None
  )
  private val Statuses =
    Vector("placed", "paid", "shipped", "cancelled", "en reparto, \"urgente\"", "a\\b")
  private val Channels = Vector(Some("web"), Some("tienda, \"centro\""), Some("teléfono"), None)

  private def email(random: java.util.Random): Option[String] = Emails(random.nextInt(Emails.size))
  private def status(random: java.util.Random): String = Statuses(random.nextInt(Statuses.size))
  private def channel(random: java.util.Random): Option[String] =
    Channels(random.nextInt(Channels.size))

  /**
   * Up to 99 999.99, always with its two places, as `numeric(12,2)` keeps it. Once the amount is
   * wider, half the amounts, by the seed, are from 10 000 000 000.00 up to 99 999 999 999 999.99:
   * more digits than `numeric(12,2)` holds, and as many as `numeric(16,2)` does.
   */
  private def amount(random: java.util.Random, shape: Shape): BigDecimal =
    if (shape.typeOf("amount").contains("numeric(12,2)") || !random.nextBoolean())
      BigDecimal(BigInt(random.nextInt(10000000)), 2)
    else
      BigDecimal(BigInt(Wide + Math.floorMod(random.nextLong(), 10000L * Wide - Wide)), 2)

  /** The least amount, in cents, that `numeric(12,2)` does not hold: 10 000 000 000.00. */
  private val Wide = 1000000000000L

  /** Fisher and Yates, here and not the library's, so that a seed means one order for good. */
  private def shuffled[A](random: java.util.Random, items: Vector[A]): Vector[A] = {
    val array = items.toBuffer
    for (i <- (array.size - 1) to 1 by -1) {
      val j = random.nextInt(i + 1)
      val kept = array(i)
      array(i) = array(j)
      array(j) = kept
    }
    array.toVector
  }
}
