package org.cscie88c.clusteranalytics.silver

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

final case class CleanResult(accepted: DataFrame, rejected: DataFrame, duplicates: Long)

object SilverPreparation {
  private val keys = Seq("machine_id", "time_stamp")
  private val optionalPercent = Seq("mem_gps", "net_in", "net_out", "disk_io_percent")

  // Reject null, NaN and infinite numbers without changing Spark ANSI settings.
  private def finite(c: Column): Column =
    c.isNotNull && !isnan(c) && abs(c) <= lit(Double.MaxValue)

  private def percent(c: Column): Column = finite(c) && c.between(0, 100)

  // Remove exact duplicates; quarantine every conflicting version of a key.
  private def unique(df: DataFrame): CleanResult = {
    val invalid = df.filter(col("reject_reason").isNotNull)
    val valid = df.filter(col("reject_reason").isNull)
    val fields = df.columns.filterNot(Set("raw_line", "reject_reason"))
    val distinct = valid.dropDuplicates(fields.toSeq)
    val conflicts = distinct.groupBy(keys.map(col): _*)
      .count().filter(col("count") > 1).drop("count")
    val rejected = invalid.unionByName(distinct.join(conflicts, keys, "inner")
      .withColumn("reject_reason", lit("conflicting_key")))
    CleanResult(distinct.join(conflicts, keys, "left_anti"), rejected,
      valid.count() - distinct.count())
  }

  // Validate required observations; keep invalid optional values as null with a count.
  def cleanUsage(df: DataFrame): CleanResult = {
    val checked = df.withColumn("machine_id", trim(col("machine_id")))
      .withColumn("reject_reason", coalesce(col("reject_reason"),
        when(col("machine_id").isNull || (length(col("machine_id")) === 0), "missing_machine")
          .when(!finite(col("time_stamp")) || col("time_stamp") < 0, "invalid_timestamp")
          .when(!percent(col("cpu_util_percent")) || !percent(col("mem_util_percent")),
            "invalid_cpu_or_memory")))
    // Check conflicts before cleaning optional values so differing raw values stay visible.
    val result = unique(checked)
    val counts = optionalPercent.map(n => when(col(n).isNotNull && !percent(col(n)), 1).otherwise(0)) :+
      when(col("mkpi").isNotNull && (!finite(col("mkpi")) || col("mkpi") < 0), 1).otherwise(0)
    val annotated = result.accepted.withColumn("optional_invalid_count", counts.reduce(_ + _))
    val cleaned = optionalPercent.foldLeft(annotated) { (data, name) =>
      data.withColumn(name, when(percent(col(name)), col(name)))
    }.withColumn("mkpi", when(finite(col("mkpi")) && col("mkpi") >= 0, col("mkpi")))
    result.copy(accepted = cleaned.drop("reject_reason", "raw_line"))
  }

  // Validate metadata versions independently from usage observations.
  def cleanMetadata(df: DataFrame): CleanResult = {
    val checked = df.withColumn("machine_id", trim(col("machine_id")))
      .withColumn("reject_reason", coalesce(col("reject_reason"),
        when(col("machine_id").isNull || (length(col("machine_id")) === 0), "missing_machine")
          .when(col("time_stamp").isNull || col("time_stamp") < 0, "invalid_timestamp")
          .when(col("cpu_num").isNull || col("cpu_num") <= 0 ||
            !percent(col("mem_size")), "invalid_capacity")))
    val result = unique(checked)
    result.copy(accepted = result.accepted.drop("reject_reason", "raw_line"))
  }

  // Match metadata in [version time, next version time), preserving unmatched usage.
  def enrich(usage: DataFrame, metadata: DataFrame): DataFrame = {
    val order = Window.partitionBy("machine_id").orderBy("time_stamp")
    val intervals = metadata.withColumn("valid_until", lead(col("time_stamp"), 1).over(order))
      .withColumnRenamed("time_stamp", "valid_from").alias("m")
    val u = usage.alias("u")
    val condition = (col("u.machine_id") === col("m.machine_id")) &&
      col("u.time_stamp") >= col("m.valid_from") &&
      (col("m.valid_until").isNull || col("u.time_stamp") < col("m.valid_until"))
    val attributes = Seq("failure_domain_1", "failure_domain_2", "cpu_num", "mem_size", "status")
    u.join(broadcast(intervals), condition, "left")
      .select((Seq(col("u.*")) ++ attributes.map(n => col(s"m.$n")) :+
        col("m.valid_from").isNotNull.as("metadata_matched")): _*)
      .withColumn("window_start_sec", (floor(col("time_stamp") / 300) * 300).cast("long"))
      .withColumn("trace_day", floor(col("time_stamp") / 86400).cast("int"))
  }
}
