package org.cscie88c.clusteranalytics.gold

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object GoldKpis {
  // Compute sample-based five-minute statistics; timestamps remain elapsed seconds.
  def windowMetrics(df: DataFrame): DataFrame = {
    val optional = Seq("mem_gps", "mkpi", "net_in", "net_out", "disk_io_percent")
    val aggregates = Seq(
      count(lit(1)).as("sample_count"),
      avg("cpu_util_percent").as("avg_cpu"), avg("mem_util_percent").as("avg_memory"),
      expr("percentile_approx(cpu_util_percent, 0.95, 10000)").as("p95_cpu"),
      expr("percentile_approx(mem_util_percent, 0.95, 10000)").as("p95_memory"),
      min("time_stamp").as("first_sample_sec"), max("time_stamp").as("last_sample_sec")
    ) ++ optional.flatMap(n => Seq(avg(n).as(s"avg_$n"), count(n).as(s"${n}_count")))
    df.groupBy("machine_id", "window_start_sec").agg(aggregates.head, aggregates.tail: _*)
  }

  // Rank observed windows; pressure rate excludes unobserved windows.
  def machineSummary(df: DataFrame): DataFrame =
    df.groupBy("machine_id").agg(
      count(lit(1)).as("observed_windows"), sum("sample_count").as("sample_count"),
      sum(col("pressure").cast("long")).as("pressure_windows"),
      sum(col("sustained_pressure").cast("long")).as("sustained_windows"),
      sum(col("low_utilization").cast("long")).as("low_windows"),
      max("avg_cpu").as("peak_window_cpu"), max("avg_memory").as("peak_window_memory"),
      avg(col("pressure").cast("double")).as("pressure_rate")
    ).orderBy(desc("pressure_rate"), asc("machine_id"))

  // Aggregate samples by their applicable metadata, including a separate unmatched group.
  def domainSummary(df: DataFrame): DataFrame =
    df.groupBy("metadata_matched", "failure_domain_1", "failure_domain_2").agg(
      count(lit(1)).as("sample_count"), countDistinct("machine_id").as("machines"),
      avg("cpu_util_percent").as("avg_cpu"), avg("mem_util_percent").as("avg_memory")
    )
}
