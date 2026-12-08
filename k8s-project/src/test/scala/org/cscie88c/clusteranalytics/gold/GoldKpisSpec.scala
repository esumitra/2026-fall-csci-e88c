package org.cscie88c.clusteranalytics.gold

import org.apache.spark.sql.functions._
import org.cscie88c.clusteranalytics.SparkTestSupport

class GoldKpisSpec extends SparkTestSupport {
  test("known fixtures produce correct averages, percentiles and sample totals") {
    val windows = GoldKpis.windowMetrics(prepared)
    val row = windows.filter((col("machine_id") === "m_1") && (col("window_start_sec") === 0)).first()
    assert(row.getAs[Long]("sample_count") == 3)
    assert(row.getAs[Double]("avg_cpu") == 90)
    assert(row.getAs[Double]("avg_memory") == 20)
    assert(row.getAs[Double]("p95_cpu") == 100)
    assert(row.getAs[Long]("mem_gps_count") == 0)
    GoldValidation.reconcile(windows, 16)
    val machine = GoldKpis.machineSummary(GoldRules(windows))
      .filter(col("machine_id") === "m_1").first()
    assert(machine.getAs[Double]("pressure_rate") == 0.75)
    assert(machine.getAs[Long]("sustained_windows") == 1)
    assert(GoldKpis.domainSummary(prepared).filter(!col("metadata_matched"))
      .first().getAs[Long]("sample_count") == 4)
  }
}
