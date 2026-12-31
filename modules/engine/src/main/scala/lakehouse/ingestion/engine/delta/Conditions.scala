package lakehouse.ingestion.engine.delta

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.lit

/**
 * Conditions joined into one, as many as a table has columns or a struct has fields (discovery
 * §20, found in E12).
 *
 * Spark walks an expression by a call for each level of it, when it reads it, when it analyses
 * it and in each rule that optimizes it. Conditions joined one after the other, as a fold or a
 * `reduce` joins them, are an expression as deep as they are many: those of some hundreds of
 * columns end the analysis with a `StackOverflowError`, or take it minutes. Joined two by two,
 * each half with the other, they are as deep as the logarithm of how many they are: eleven
 * levels for two thousand.
 *
 * What a row is told is the same either way: `AND` gives the same of the same conditions
 * however they are grouped, with those that are null as well.
 */
private[engine] object Conditions {

  /** Whether every one of the conditions holds; true, of none. */
  def all(conditions: Seq[Column]): Column = {
    def joined(of: Vector[Column]): Column =
      if (of.size == 1) of.head
      else {
        val (first, rest) = of.splitAt(of.size / 2)
        joined(first) && joined(rest)
      }
    if (conditions.isEmpty) lit(true) else joined(conditions.toVector)
  }
}
