package lakehouse.ingestion.engine.files

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.SerializableConfiguration

/**
 * The schema of each file of Parquet of a batch, as its footer has it (ADR-0025 §7): the schema
 * of Parquet, and the schema of Spark that a writer of Spark keeps beside it, which Spark's reader
 * takes in its place. Files with the same are read together, by Spark, which reads the footer of
 * one of them for the schema of all; files with another are read apart, so that a column of two
 * types is no failure of Spark's merge of schemas but a type of each, which the read holds to the
 * wider.
 *
 * '''One job, a task for each file''', as `FileBytes` looks at the bytes of each: a batch may
 * have many files, and a job for each would cost a job for each. A file whose footer cannot be
 * read fails the job, and the batch is then read a file at a time (ADR-0023 §3): one file is no
 * group, and is not looked at here. Its footer is looked at before its read all the same, for the
 * codecs that it is in (`FileCodecs.ofParquetAlone`), and a file whose footer cannot be read at
 * that look is given to no reader.
 *
 * The schema alone: whether a file has a row is what the read of its group counts, on what it
 * kept of the files (`Part.Whole.rows`), and not what its footer says.
 */
object ParquetFooters {

  /** Where a writer of Spark keeps its schema among the metadata of a footer. */
  private val SparkSchema = "org.apache.spark.sql.parquet.row.metadata"

  /**
   * @param locations each file, as Spark is given it to read
   * @return the schema of each as a text, the same for two files whose rows Spark reads under one
   *   schema, in their order
   */
  def of(spark: SparkSession, locations: Vector[String]): Vector[String] =
    if (locations.isEmpty) Vector.empty
    else {
      val hadoop = new SerializableConfiguration(spark.sessionState.newHadoopConf())
      val found = spark.sparkContext
        .parallelize(locations.zipWithIndex, locations.size)
        .map { case (location, index) => index -> footerOf(location, hadoop.value) }
        .collect()
        .toMap
      locations.indices.toVector.map(found)
    }

  private def footerOf(location: String, hadoop: Configuration): String = {
    val reader =
      ParquetFileReader.open(HadoopInputFile.fromPath(new HadoopPath(location), hadoop))
    try {
      val metadata = reader.getFooter.getFileMetaData
      val ofSpark = Option(metadata.getKeyValueMetaData.get(SparkSchema)).getOrElse("")
      s"${metadata.getSchema}\n$ofSpark"
    } finally reader.close()
  }
}
