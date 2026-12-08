package org.cscie88c.clusteranalytics.silver

import org.apache.spark.sql.functions._
import org.cscie88c.clusteranalytics.SparkTestSupport

class SilverPreparationSpec extends SparkTestSupport {
  test("cleaning reconciles invalid rows, exact duplicates and conflicting keys") {
    val result = SilverPreparation.cleanUsage(usage)
    assert(result.accepted.count() == 16)
    assert(result.rejected.count() == 3)
    assert(result.duplicates == 1)
    assert(result.rejected.filter(col("reject_reason") === "conflicting_key").count() == 2)
    val optional = result.accepted.filter(col("machine_id") === "m_4").first()
    assert(optional.getAs[Int]("optional_invalid_count") == 3)
    assert(optional.isNullAt(result.accepted.schema.fieldIndex("net_in")))
  }

  test("metadata matches its start inclusively and preserves unmatched samples") {
    val data = prepared
    assert(data.count() == 16)
    assert(data.filter(col("time_stamp") === 600).first().getAs[Long]("failure_domain_1") == 2)
    assert(data.filter(col("time_stamp") === 360).first().getAs[Long]("failure_domain_1") == 1)
    assert(data.filter(!col("metadata_matched")).count() == 4)
    assert(data.filter(col("time_stamp") === 0.5).first().getAs[Long]("window_start_sec") == 0)
  }

  test("null, NaN, infinity and negative required measurements are rejected") {
    val invalid = usage.limit(1).withColumn("cpu_util_percent", lit(Double.NaN))
    val infinity = usage.limit(1).withColumn("time_stamp", lit(Double.PositiveInfinity))
    val missing = usage.limit(1).withColumn("machine_id", lit(null).cast("string"))
    val negative = usage.limit(1).withColumn("mem_util_percent", lit(-1.0))
    assert(SilverPreparation.cleanUsage(invalid.unionByName(infinity)
      .unionByName(missing).unionByName(negative)).rejected.count() == 4)
  }

  test("conflicting metadata keys are quarantined and exact copies counted") {
    val first = metadata.filter(col("machine_id") === "m_1").filter(col("time_stamp") === 0)
    val data = first.unionByName(first).unionByName(first.withColumn("cpu_num", lit(48L)))
    val result = SilverPreparation.cleanMetadata(data)
    assert(result.accepted.count() == 0)
    assert(result.rejected.count() == 2)
    assert(result.duplicates == 1)
  }
}
