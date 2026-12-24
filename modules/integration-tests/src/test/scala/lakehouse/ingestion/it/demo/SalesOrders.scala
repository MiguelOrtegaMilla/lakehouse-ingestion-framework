package lakehouse.ingestion.it.demo

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager, SQLException}
import java.time.Instant
import java.time.temporal.ChronoUnit

import scala.collection.immutable.SortedMap
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.RunSession
import lakehouse.ingestion.it.support.{LocalSparkSuite, TableGenerator}
import lakehouse.ingestion.it.support.TableGenerator.{Change, Mix, Round, Row, Table, Window}
import org.apache.spark.sql.SparkSession

/**
 * The table of the example source `sales.orders` (`conf/sources/sales.orders.yaml`), in the
 * database `sales` of the local PostgreSQL (`docker/docker-compose.yml`): made, filled and
 * changed by `TableGenerator`, as the applications of the source would (`docs/demo.md`,
 * `scripts/demo.sh`).
 *
 * It is test code, run with `integration-tests/Test/runMain`, and is in no artifact of the
 * application: the engine never writes to a source. It connects as `sales_owner`, the role of
 * the source system, with the password in `SALES_OWNER_PASSWORD`.
 *
 *  - `--create` makes `public.orders` and fills it, a round a week from the `start` of the
 *    example up to two minutes ago by the clock of the database, so that the first run of the
 *    source reads every row of it. `--from` gives it another start, for a source that is given
 *    the same one: a table that goes back as far on whichever day it is made.
 *  - `--changes` changes the table as it is, at moments of the last minute by that clock:
 *    rows inserted, updated and deleted. A run reads them once the clock is a minute past them,
 *    the `safety_margin` of the example.
 *
 *  - `--verify` reads the tables that the example source writes in a lake, and holds them to
 *    the table as it is now: Silver has one row for each key, the keys of the source and no
 *    others unless they are marked deleted, with the values of the source and no email in
 *    clear; Bronze has the image of every row; and the keys of `--erased` are in neither.
 *    It ends in 0 or in 1, and says what it looked at.
 *
 * Neither of the first two leaves a transaction open, nor a row behind its window: what a run is to read of the
 * table is then every row of it, and the generator's tests (`GeneratedTableSpec`) are where
 * what a load loses is shown.
 */
object SalesOrders {

  val Orders = "public.orders"

  /** The `load.watermark.start` of the example: no row before it is the source's. */
  val Start: Instant = Instant.parse("2026-01-01T00:00:00Z")

  /** A fill and its changes are the same on any machine and any day, but for their moments. */
  private val Seed = 20260101L

  private val Week = 7L * 24 * 3600

  /** A week of orders: some new, some changed, a few deleted, and moments that rows share. */
  private val Weekly = Mix(inserts = 40, updates = 12, deletes = 3, ties = 2, replaced = 2)

  /** The changes of a minute. */
  private val Changes = Mix(inserts = 5, updates = 5, deletes = 2, ties = 1, replaced = 1)

  /** What `create` made: how many rows the table has, in how many rounds, and up to when. */
  final case class Made(rows: Int, rounds: Int, through: Instant)

  /** The rounds of a fill: a week each from `from`, the last one cut at `until`. */
  def rounds(from: Instant, until: Instant): Vector[Window] =
    Iterator
      .iterate(from)(_.plusSeconds(Week))
      .takeWhile(_.isBefore(until))
      .map(lower => Window(lower, Seq(lower.plusSeconds(Week), until).min))
      .toVector

  /**
   * Makes the table, and fills it a round a week from `from` up to `until`.
   *
   * @param connect a connection as the owner of the table, each time it is called
   * @param from the `load.watermark.start` of the source that is to read it
   */
  def create(connect: () => Connection, until: Instant, from: Instant = Start): Made = {
    require(until.isAfter(from.plusSeconds(1)), s"nothing to fill between $from and $until")
    Using.resource(connect())(TableGenerator.create(_, Orders))
    val windows = rounds(from, until)
    val filled = windows.zipWithIndex.foldLeft(TableGenerator.Table.Empty) {
      case (before, (window, index)) =>
        // The first week has nothing yet to change.
        val mix =
          if (before.rows.size >= Weekly.updates + Weekly.deletes) Weekly
          else
            Weekly.copy(
              updates = 0,
              deletes = 0
            )
        write(TableGenerator.round(Seed, index + 1, window, before, mix), before, connect)
    }
    Made(filled.rows.size, windows.size, until)
  }

  /**
   * Changes the table as it is now, at moments of `window`.
   *
   * @return the changes, as they were committed
   */
  def change(connect: () => Connection, window: Window): Round = {
    val rows = Using.resource(connect())(TableGenerator.readBack(_, Orders))
    require(rows.nonEmpty, s"$Orders has no rows: make it with --create first")
    val before =
      TableGenerator.Table(
        SortedMap.from(rows.map(row => row.orderId -> row)),
        rows.map(_.orderId).max,
        Set.empty
      )
    // The seed is spread over the rows that are there: the changes of one table are one series.
    val round = TableGenerator.round(Seed ^ before.lastKey, 1, window, before, Changes)
    write(round, before, connect)
    round
  }

  private def write(round: Round, before: Table, connect: () => Connection): Table = {
    Using.resource(TableGenerator.write(round, Orders, connect))(_ => ())
    round.whenRead(before)
  }

  /** The time of the database, to the second, which is the clock that a run reads it by. */
  def databaseNow(c: Connection): Instant =
    Using.resource(c.createStatement()) { statement =>
      val result = statement.executeQuery("SELECT now()")
      result.next()
      result.getTimestamp(1).toInstant.truncatedTo(ChronoUnit.SECONDS)
    }

  /** A row of Silver of the example source, by the columns of the source and the mark of a delete. */
  final case class InSilver(
      orderId: Long,
      customerEmail: Option[String],
      amount: BigDecimal,
      status: String,
      updatedAt: Instant,
      deleted: Boolean
  )

  /**
   * What the tables of the example source have, read once.
   *
   * @param silver every row of Silver, those marked deleted among them
   * @param bronze the image of a row that each row of Bronze is: its key and when it changed
   */
  final case class Lake(silver: Seq[InSilver], bronze: Set[(Long, Instant)])

  /**
   * What does not hold of a lake against the table of the source as it is, once the source has
   * been run into Bronze and into Silver and its deletes reconciled. Nothing, if it holds.
   *
   * @param erased keys that were erased, from the source first: no table is to have a row of them
   */
  def compare(source: Seq[Row], lake: Lake, erased: Set[Long]): Seq[String] = {
    def some(keys: Iterable[Long]): String = {
      val sorted = keys.toSeq.sorted
      sorted.take(5).mkString(", ") + (if (sorted.size > 5) s" and ${sorted.size - 5} more" else "")
    }
    val ofSource = source.map(row => row.orderId -> row).toMap
    val twice = lake.silver.groupBy(_.orderId).collect { case (key, rows) if rows.size > 1 => key }
    val there = lake.silver.filterNot(_.deleted).map(row => row.orderId -> row).toMap
    val missing = ofSource.keySet -- there.keySet
    val gone = there.keySet -- ofSource.keySet
    val different = ofSource.collect {
      case (key, row) if there.get(key).exists { silver =>
            silver.amount.compare(row.amount) != 0 || silver.status != row.status ||
            silver.updatedAt != row.updatedAt
          } =>
        key
    }
    val emails = source.flatMap(_.customerEmail).toSet
    val inClear = lake.silver.filter(_.customerEmail.exists(emails)).map(_.orderId)
    val unmasked = ofSource.collect {
      case (key, row)
          if there.get(key).exists(_.customerEmail.isDefined != row.customerEmail.isDefined) =>
        key
    }
    val notInBronze = source.collect {
      case row if !lake.bronze(row.orderId -> row.updatedAt) => row.orderId
    }
    val erasedInSilver = lake.silver.map(_.orderId).filter(erased)
    val erasedInBronze = lake.bronze.map(_._1).filter(erased)
    val erasedInSource = ofSource.keySet.filter(erased)
    Seq(
      twice -> "Silver has more than one row for the keys",
      missing -> "Silver lacks, or has marked deleted, keys that the source has:",
      gone -> "Silver has, not marked deleted, keys that the source no longer has:",
      different -> "Silver has other values than the source for the keys",
      inClear -> "Silver has an email of the source in clear, in the rows of the keys",
      unmasked -> "Silver has an email where the source has none, or none where it has one, for the keys",
      notInBronze -> "Bronze lacks the image that the source has now of the keys",
      erasedInSilver -> "Silver has rows of keys that were erased:",
      erasedInBronze -> "Bronze has rows of keys that were erased:",
      erasedInSource -> "the source still has keys that were erased, and a run brings them back:"
    ).collect { case (keys, what) if keys.nonEmpty => s"$what ${some(keys)}" }
  }

  /** The tables of the example source under `lake`, read by a session that is closed after. */
  private def read(lake: Path): Lake = {
    val scratch = Files.createTempDirectory("sales-orders-verify-")
    val session = LocalSparkSuite
      .baseConf(scratch, "sales-orders-verify")
      .foldLeft(SparkSession.builder()) { case (builder, (key, value)) =>
        builder.config(key, value)
      }
      .getOrCreate()
    try {
      def table(name: String) = session.read.format("delta").load(lake.resolve(name).toUri.toString)
      val silver = table("silver/sales/orders")
        .select("order_id", "customer_email", "amount", "status", "updated_at", "_is_deleted")
        .collect()
        .toSeq
        .map { row =>
          InSilver(
            row.getLong(0),
            Option(row.getString(1)),
            BigDecimal(row.getDecimal(2)),
            row.getString(3),
            row.getTimestamp(4).toInstant,
            !row.isNullAt(5) && row.getBoolean(5)
          )
        }
      val bronze = table("bronze/sales/orders")
        .select("order_id", "updated_at")
        .collect()
        .map(row => row.getLong(0) -> row.getTimestamp(1).toInstant)
        .toSet
      Lake(silver, bronze)
    } finally {
      RunSession.close(session)
      LocalSparkSuite.deleteRecursively(scratch)
    }
  }

  /** The keys of a file as `erase` takes one: a first line that names the key, and a key a line. */
  private def keysOf(file: Path): Set[Long] =
    Files
      .readAllLines(file, UTF_8)
      .asScala
      .toSeq
      .drop(1)
      .map(_.trim)
      .filter(_.nonEmpty)
      .map(_.toLong)
      .toSet

  private val Usage =
    """usage: SalesOrders --create [--from <instant>] | --changes | --verify --lake <directory>
      |                   [--erased <file of keys>]   [--url <jdbc url of the database sales>]
      |  --create   makes public.orders, filled from 2026-01-01, or from --from, up to two
      |             minutes ago
      |  --changes  inserts, updates and deletes rows of it, at moments of the last minute
      |  --verify   holds the tables of sales.orders in a lake to public.orders as it is now,
      |             and to the keys of --erased being in neither; ends in 0 or in 1
      |The password of sales_owner is read from SALES_OWNER_PASSWORD.""".stripMargin

  private val Options = Set("--url", "--from", "--lake", "--erased")

  def main(args: Array[String]): Unit = {
    val (command, options) = args.toList match {
      case command :: rest if rest.size % 2 == 0 =>
        val pairs = rest.grouped(2).map(pair => pair.head -> pair(1)).toMap
        if (pairs.size != rest.size / 2 || !pairs.keySet.subsetOf(Options)) fail(Usage)
        command -> pairs
      case _ => fail(Usage)
    }
    val url = options.getOrElse("--url", "jdbc:postgresql://localhost:5432/sales")
    val password =
      sys.env.get("SALES_OWNER_PASSWORD").filter(_.nonEmpty).getOrElse {
        fail(
          "SALES_OWNER_PASSWORD is not set: " +
            "export SALES_OWNER_PASSWORD=\"$(cat docker/secrets/sales_owner_password)\""
        )
      }
    val connect = () => DriverManager.getConnection(url, "sales_owner", password)
    val now = Using.resource(connect())(databaseNow)
    command match {
      case "--create" =>
        val from = options.get("--from").fold(Start) { said =>
          try Instant.parse(said)
          catch {
            case _: java.time.DateTimeException => fail(s"--from $said is no instant\n$Usage")
          }
        }
        val made =
          try create(connect, now.minusSeconds(120), from)
          catch {
            case there: SQLException if there.getSQLState == "42P07" =>
              fail(
                s"$Orders is there already. It is changed with --changes; to make it again, " +
                  s"drop it first, as sales_owner"
              )
          }
        println(
          s"$Orders was made, with ${made.rows} rows changed in ${made.rounds} rounds of a " +
            s"week, from $from to ${made.through}."
        )
      case "--changes" =>
        val window = Window(now.minusSeconds(60), now)
        val round = change(connect, window)
        def count(kind: Change => Boolean) = round.committed.count(kind)
        println(
          s"$Orders was changed at moments after ${window.lower} and up to ${window.upper}: " +
            s"${count(_.isInstanceOf[Change.Insert])} rows inserted, " +
            s"${count(_.isInstanceOf[Change.Update])} updated and " +
            s"${count(_.isInstanceOf[Change.Delete])} deleted. A run reads them once the " +
            s"clock of the database is a minute past ${window.upper}."
        )
      case "--verify" =>
        val lake = Paths.get(options.getOrElse("--lake", fail(Usage)))
        val erased = options.get("--erased").fold(Set.empty[Long])(file => keysOf(Paths.get(file)))
        val source = Using.resource(connect())(TableGenerator.readBack(_, Orders))
        val found = read(lake)
        val problems = compare(source, found, erased)
        val marked = found.silver.count(_.deleted)
        println(
          s"$Orders has ${source.size} rows. Silver has ${found.silver.size - marked} rows and " +
            s"$marked more that are marked deleted; Bronze has ${found.bronze.size} images of " +
            s"${found.bronze.map(_._1).size} keys." +
            (if (erased.nonEmpty) s" ${erased.size} keys were erased." else "")
        )
        if (problems.isEmpty)
          println(
            "The lake holds to the source: one row of Silver for each key, with the values of " +
              "the source and no email in clear, the keys that the source no longer has marked " +
              "deleted, the image of every row in Bronze" +
              (if (erased.nonEmpty) ", and no row of an erased key in either table." else ".")
          )
        else {
          problems.foreach(problem => System.err.println(s"error: $problem"))
          System.err.println(
            s"The lake does not hold to the source: ${problems.size} of the checks failed."
          )
          sys.exit(1)
        }
      case _ => fail(Usage)
    }
  }

  private def fail(message: String): Nothing = {
    System.err.println(message)
    sys.exit(64)
  }
}
