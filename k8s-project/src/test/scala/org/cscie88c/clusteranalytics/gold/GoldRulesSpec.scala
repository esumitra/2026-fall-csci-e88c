package org.cscie88c.clusteranalytics.gold

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.cscie88c.clusteranalytics.SparkTestSupport

class GoldRulesSpec extends SparkTestSupport {
  private def input(rows: (String, Long, Double, Double, Long)*): DataFrame = {
    import spark.implicits._
    rows.toDF("machine_id", "window_start_sec", "avg_cpu", "avg_memory", "sample_count")
  }

  test("pressure boundaries are inclusive and low-utilization boundaries exclusive") {
    val data = GoldRules(input(("cpu", 0, 80, 10, 3), ("memory", 0, 20, 90, 3),
      ("low", 0, 9, 19, 3), ("edge", 0, 10, 20, 3)))
    assert(data.filter(col("pressure")).count() == 2)
    assert(data.filter(col("low_utilization")).select("machine_id").first().getString(0) == "low")
  }

  test("sustained pressure starts at the third adjacent window and resets after a gap") {
    val data = GoldRules(input(("m", 0, 80, 10, 3), ("m", 300, 80, 10, 3),
      ("m", 600, 80, 10, 3), ("m", 1200, 80, 10, 3)))
    assert(data.filter(col("sustained_pressure")).count() == 1)
    assert(data.filter(col("sustained_pressure")).first().getAs[Long]("window_start_sec") == 600)
  }

  test("CPU changes use percentage points, require adjacency and exceed 30 strictly") {
    val data = GoldRules(input(("m", 0, 10, 20, 1), ("m", 300, 40, 20, 3),
      ("m", 600, 71, 20, 3), ("m", 1200, 10, 20, 3)))
    assert(data.filter(col("abrupt_cpu_change")).count() == 1)
    assert(data.filter(col("sparse_window")).count() == 1)
    assert(data.filter(col("window_start_sec") === 1200).first()
      .isNullAt(data.schema.fieldIndex("cpu_change_pp")))
  }
}
