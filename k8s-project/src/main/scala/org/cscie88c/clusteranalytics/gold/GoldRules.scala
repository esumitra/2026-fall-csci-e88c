package org.cscie88c.clusteranalytics.gold

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

final case class RuleConfig(
    cpuPressure: Double = 80, memoryPressure: Double = 90,
    lowCpu: Double = 10, lowMemory: Double = 20,
    cpuChange: Double = 30, minSamples: Int = 3
) {
  require(Seq(cpuPressure, memoryPressure, lowCpu, lowMemory, cpuChange)
    .forall(x => !x.isNaN && x >= 0 && x <= 100), "Thresholds must be within 0-100")
  require(minSamples > 0, "minSamples must be positive")
}

object GoldRules {
  // Flag pressure and changes; missing windows break the three-window sequence.
  def apply(df: DataFrame, cfg: RuleConfig = RuleConfig()): DataFrame = {
    val order = Window.partitionBy("machine_id").orderBy("window_start_sec")
    df.withColumn("pressure", col("avg_cpu") >= cfg.cpuPressure || col("avg_memory") >= cfg.memoryPressure)
      .withColumn("low_utilization", col("avg_cpu") < cfg.lowCpu && col("avg_memory") < cfg.lowMemory)
      .withColumn("sparse_window", col("sample_count") < cfg.minSamples)
      .withColumn("cpu_change_pp", when(
        col("window_start_sec") - lag(col("window_start_sec"), 1).over(order) === 300,
        col("avg_cpu") - lag(col("avg_cpu"), 1).over(order)))
      .withColumn("abrupt_cpu_change", coalesce(abs(col("cpu_change_pp")) > cfg.cpuChange, lit(false)))
      .withColumn("sustained_pressure", coalesce(
        col("pressure") && lag(col("pressure"), 1).over(order) && lag(col("pressure"), 2).over(order) &&
          (col("window_start_sec") - lag(col("window_start_sec"), 1).over(order) === 300) &&
          (col("window_start_sec") - lag(col("window_start_sec"), 2).over(order) === 600),
        lit(false)))
  }
}
