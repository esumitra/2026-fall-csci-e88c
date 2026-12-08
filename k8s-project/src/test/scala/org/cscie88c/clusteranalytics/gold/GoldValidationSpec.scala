package org.cscie88c.clusteranalytics.gold

import java.nio.file.Files
import org.apache.spark.sql.functions._
import org.cscie88c.clusteranalytics.SparkTestSupport

class GoldValidationSpec extends SparkTestSupport {
  test("duplicate keys and mismatched totals fail validation") {
    val data = GoldRules(GoldKpis.windowMetrics(prepared))
    intercept[IllegalArgumentException] {
      GoldValidation.uniqueKeys(data.unionByName(data), Seq("machine_id", "window_start_sec"))
    }
    intercept[IllegalArgumentException] { GoldValidation.reconcile(data, 99) }
  }

  test("Parquet round trips compare equal despite nullable schema changes") {
    val data = GoldRules(GoldKpis.windowMetrics(prepared))
    val path = Files.createTempDirectory("gold-baseline").resolve("data").toString
    data.write.parquet(path)
    assert(GoldValidation.compareRuns(data, spark.read.parquet(path)).count() == 0)
  }

  test("comparison detects missing windows, changed counts and changed values") {
    val data = GoldRules(GoldKpis.windowMetrics(prepared))
    val changed = data.withColumn("sample_count", col("sample_count") + 1)
    assert(GoldValidation.compareRuns(changed, data).count() == data.count())
    assert(GoldValidation.compareRuns(data.limit(1), data).count() == data.count() - 1)
    val withinTolerance = data.withColumn("avg_cpu", col("avg_cpu") + 1e-10)
    assert(GoldValidation.compareRuns(withinTolerance, data).count() == 0)
    val beyondTolerance = data.withColumn("avg_cpu", col("avg_cpu") + 0.1)
    assert(GoldValidation.compareRuns(beyondTolerance, data).count() == data.count())
  }
}
