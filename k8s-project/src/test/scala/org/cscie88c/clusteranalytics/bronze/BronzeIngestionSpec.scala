package org.cscie88c.clusteranalytics.bronze

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import org.apache.spark.sql.functions._
import org.cscie88c.clusteranalytics.SparkTestSupport

class BronzeIngestionSpec extends SparkTestSupport {
  test("explicit schemas preserve fractional timestamps and nullable measurements") {
    val data = usage
    assert(data.count() == 20)
    assert(data.filter(col("machine_id") === "m_4").first().getAs[Double]("time_stamp") == 0.5)
    assert(data.filter(col("machine_id") === "m_1").first().isNullAt(data.schema.fieldIndex("mem_gps")))
  }

  test("wrong widths and failed numeric conversions retain their raw lines") {
    val file = Files.createTempFile("invalid-usage", ".csv")
    try {
      Files.write(file, "m,0,abc,10,,,1,2,3\nm,0,10\nm,0,10,10,,,1,2,3,extra\n".getBytes(StandardCharsets.UTF_8))
      val data = BronzeIngestion.read(spark, file.toString, BronzeIngestion.usageSchema)
      assert(data.filter(col("reject_reason") === "invalid_csv").count() == 3)
      assert(data.filter(col("raw_line").isNull).count() == 0)
    } finally Files.deleteIfExists(file)
  }
}
