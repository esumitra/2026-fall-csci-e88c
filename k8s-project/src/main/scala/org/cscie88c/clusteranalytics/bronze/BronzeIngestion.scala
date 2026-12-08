package org.cscie88c.clusteranalytics.bronze

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object BronzeIngestion {
  val usageSchema: StructType = new StructType()
    .add("machine_id", StringType).add("time_stamp", DoubleType)
    .add("cpu_util_percent", DoubleType).add("mem_util_percent", DoubleType)
    .add("mem_gps", DoubleType).add("mkpi", DoubleType)
    .add("net_in", DoubleType).add("net_out", DoubleType)
    .add("disk_io_percent", DoubleType)

  val metadataSchema: StructType = new StructType()
    .add("machine_id", StringType).add("time_stamp", LongType)
    .add("failure_domain_1", LongType).add("failure_domain_2", StringType)
    .add("cpu_num", LongType).add("mem_size", DoubleType).add("status", StringType)

  // Parse headerless Alibaba CSV and retain the source line for rejected records.
  def read(spark: SparkSession, path: String, schema: StructType): DataFrame = {
    val parserSchema = schema.add("_corrupt_record", StringType)
    spark.read.text(path)
      .withColumn("parsed", from_csv(col("value"), parserSchema,
        Map("mode" -> "PERMISSIVE", "columnNameOfCorruptRecord" -> "_corrupt_record")))
      .select(col("value").as("raw_line"), col("parsed.*"))
      .withColumn("reject_reason",
        when((size(split(col("raw_line"), ",", -1)) =!= schema.length) ||
          col("_corrupt_record").isNotNull, lit("invalid_csv")))
      .drop("_corrupt_record")
  }
}
